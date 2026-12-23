// Regression test for the endpoint half of the idle-close fix (the destination half is covered
// by test_socks_idle_close.cpp): an idle EOF on the HTTP/2 endpoint socket must be handled by
// `Http2Upstream::net_handler()` even though libevent has already cleared EV_READ by the time
// the event is raised.
//
// Unlike `DirectUpstream`, whose reads can be re-enabled through `update_flow_control()` ->
// `tcp_socket_set_read_enabled()`, the endpoint socket's reads are enabled once at connect and
// never re-enabled, so this handler is the only place an idle endpoint EOF can be observed.

#ifdef _WIN32

// The test drives POSIX sockets directly; port it to a portable socket layer before enabling it here.
#include <gtest/gtest.h>

TEST(Http2UpstreamTest, SkippedOnWindows) {
    GTEST_SKIP() << "the test drives POSIX sockets directly";
}

#else

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "common/logger.h"
#include "common/socket_address.h"
#include "http2_upstream.h"
#include "vpn/event_loop.h"
#include "vpn/internal/vpn_client.h"
#include "vpn/utils.h"

using namespace ag;
using namespace std::chrono_literals;

// Create a listening socket bound to an arbitrary loopback port.
static int tcp_listen(uint16_t *out_port, int receive_buffer_size = 0) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    if (receive_buffer_size > 0) { // accepted sockets inherit it
        setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &receive_buffer_size, sizeof(receive_buffer_size));
    }
    sockaddr_in sa = {};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sa.sin_port = 0;
    if (0 != ::bind(fd, (sockaddr *) &sa, sizeof(sa)) || 0 != ::listen(fd, 8)) {
        ::close(fd);
        return -1;
    }
    socklen_t len = sizeof(sa);
    getsockname(fd, (sockaddr *) &sa, &len);
    *out_port = ntohs(sa.sin_port);
    return fd;
}

namespace ag {

class Http2UpstreamTest : public ::testing::Test {
public:
    DeclPtr<VpnEventLoop, &vpn_event_loop_destroy> ev_loop{vpn_event_loop_create()};
    vpn_client::Parameters parameters = {
            .ev_loop = this->ev_loop.get(),
    };
    std::unique_ptr<VpnClient> vpn;
    std::unique_ptr<Http2Upstream> upstream;
    TcpSocketPtr socket;
    uint16_t endpoint_port = 0;
    VpnError connect_error = {};
    std::thread worker;
    std::mutex guard;
    std::condition_variable cv;
    bool eof_seen = false;
    bool connected = false;
    std::optional<ServerEvent> last_server_event;
    SteadyClock::time_point last_server_event_at;

    void SetUp() override {
        Logger::set_log_level(LOG_LEVEL_TRACE);

        this->vpn = std::make_unique<VpnClient>(this->parameters);
        this->upstream = std::make_unique<Http2Upstream>(
                VpnUpstreamProtocolConfig{}, 0, this->vpn.get(), ServerHandler{server_handler, this});

        this->worker = std::thread([loop = this->ev_loop.get()] {
            if (0 != vpn_event_loop_run(loop)) {
                abort();
            }
        });
    }

    void TearDown() override {
        vpn_event_loop_stop(this->ev_loop.get());
        if (this->worker.joinable()) {
            this->worker.join();
        }
        this->upstream.reset();
        this->socket.reset();
    }

    /**
     * Create a socket connected to the test endpoint and enable reading. Must run on the event
     * loop: `TcpSocket` state is not thread-safe, and the loop may process the connect completion
     * while `tcp_socket_connect()` is still on the stack.
     */
    void connect_socket(uint16_t port) {
        this->endpoint_port = port;
        bool dispatched = vpn_event_loop_dispatch_sync(
                this->ev_loop.get(),
                [](void *arg) {
                    auto *self = (Http2UpstreamTest *) arg;

                    TcpSocketParameters socket_parameters = {
                            .ev_loop = self->ev_loop.get(),
                            .handler = {socket_handler, self},
                            .timeout = Millis{},
                            .socket_manager = nullptr,
                            .read_threshold = 0,
                            .log_prefix = "test-endpoint",
                    };
                    self->socket.reset(tcp_socket_create(&socket_parameters));
                    if (self->socket == nullptr) {
                        self->connect_error = {-1, "Failed to create the test socket"};
                        return;
                    }

                    SocketAddress endpoint("127.0.0.1", self->endpoint_port);
                    TcpSocketConnectParameters connect_parameters = {.peer = &endpoint};
                    self->connect_error = tcp_socket_connect(self->socket.get(), &connect_parameters);
                    if (self->connect_error.code == 0) {
                        tcp_socket_set_read_enabled(self->socket.get(), true);
                    }
                },
                this);
        ASSERT_TRUE(dispatched);
        ASSERT_EQ(this->connect_error.code, 0) << this->connect_error.text;
    }

    /**
     * Inject the socket into the upstream and drive a readable event on the event loop, the way
     * the socket layer does when it raises one (normally the upstream's socket is created by
     * `open_session()`).
     */
    void drive_readable_event() {
        bool dispatched = vpn_event_loop_dispatch_sync(
                this->ev_loop.get(),
                [](void *arg) {
                    auto *self = (Http2UpstreamTest *) arg;
                    self->upstream->m_socket = std::move(self->socket);
                    Http2Upstream::net_handler(self->upstream.get(), TCP_SOCKET_EVENT_READABLE, nullptr);
                },
                this);
        ASSERT_TRUE(dispatched);
    }

    /** Run the function on the event loop and wait until it returns */
    void run_on_event_loop(std::function<void()> function) {
        bool dispatched = vpn_event_loop_dispatch_sync(
                this->ev_loop.get(),
                [](void *arg) {
                    (*(std::function<void()> *) arg)();
                },
                &function);
        ASSERT_TRUE(dispatched);
    }

    /** Start an HTTP/2 session on the socket. Must run on the event loop, as well as the next two functions. */
    void start_session() {
        this->upstream->m_socket = std::move(this->socket);
        ASSERT_TRUE(this->upstream->establish_http_session());
    }

    /** Write that much data to the socket of the session */
    void write_data(size_t size) {
        std::vector<uint8_t> data(size);
        VpnError error = tcp_socket_write(this->upstream->m_socket.get(), data.data(), data.size());
        ASSERT_EQ(error.code, 0) << error.text;
    }

    void issue_health_check(bool need_result) {
        this->upstream->do_health_check(need_result);
    }

    /** Accept the connection of `connect_socket()` */
    int accept_connection(int listen_fd) {
        int conn = -1;
        for (auto deadline = std::chrono::steady_clock::now() + 5s;
                conn < 0 && std::chrono::steady_clock::now() < deadline;) {
            pollfd p = {listen_fd, POLLIN, 0};
            if (0 < poll(&p, 1, 100)) {
                conn = ::accept(listen_fd, nullptr, nullptr);
            }
        }
        std::unique_lock l(this->guard);
        bool is_connected = this->cv.wait_for(l, 5s, [this] {
            return this->connected;
        });
        if (!is_connected && conn >= 0) {
            ::close(conn);
            conn = -1;
        }
        return conn;
    }

    /** Wait until the upstream raises an event */
    std::optional<ServerEvent> wait_server_event(Millis timeout) {
        std::unique_lock l(this->guard);
        this->cv.wait_for(l, timeout, [this] {
            return this->last_server_event.has_value();
        });
        return this->last_server_event;
    }

    static void socket_handler(void *arg, TcpSocketEvent what, void *) {
        auto *self = (Http2UpstreamTest *) arg;
        if (what == TCP_SOCKET_EVENT_CONNECTED) {
            std::scoped_lock l(self->guard);
            self->connected = true;
            self->cv.notify_all();
        }
        if (what != TCP_SOCKET_EVENT_READABLE) {
            return;
        }
        if (std::holds_alternative<tcp_socket::Eof>(tcp_socket_peek(self->socket.get()))) {
            std::scoped_lock l(self->guard);
            self->eof_seen = true;
            self->cv.notify_all();
        }
    }

    static void server_handler(void *arg, ServerEvent what, void *) {
        auto *self = (Http2UpstreamTest *) arg;
        std::scoped_lock l(self->guard);
        self->last_server_event = what;
        self->last_server_event_at = SteadyClock::now();
        self->cv.notify_all();
    }
};

} // namespace ag

TEST_F(Http2UpstreamTest, IdleEndpointClose) {
    // A minimal "endpoint": accepts one connection and closes it immediately.
    uint16_t endpoint_port = 0;
    int listen_fd = tcp_listen(&endpoint_port);
    ASSERT_GE(listen_fd, 0);

    this->connect_socket(endpoint_port);

    int conn = this->accept_connection(listen_fd);
    ASSERT_GE(conn, 0) << "the socket did not connect to the test endpoint";
    ::close(conn);
    ::close(listen_fd);

    {
        std::unique_lock l(this->guard);
        ASSERT_TRUE(this->cv.wait_for(l, 5s, [this] {
            return this->eof_seen;
        })) << "the socket did not report an idle EOF";
    }
    ASSERT_FALSE(tcp_socket_is_read_enabled(this->socket.get()))
            << "EV_READ should already be cleared when the EOF event is raised";

    this->drive_readable_event();

    EXPECT_EQ(this->last_server_event, SERVER_EVENT_SESSION_CLOSED)
            << "an idle endpoint EOF was not handled by the upstream";
}

// The endpoint receives the data as slowly as `BYTES_PER_READ` in `READ_INTERVAL`, or not at all, and never answers.
struct SilentEndpointTest : public Http2UpstreamTest {
    static constexpr Millis HEALTH_CHECK_TIMEOUT{500};
    static constexpr int RECEIVE_BUFFER_SIZE = 64 * 1024;
    static constexpr size_t DATA_SIZE = 2 * 1024 * 1024;
    static constexpr size_t BYTES_PER_READ = 64 * 1024;
    static constexpr Millis READ_INTERVAL{50};

    int listen_fd = -1;
    int conn = -1;
    SteadyClock::time_point started_at;

    void SetUp() override {
        Http2UpstreamTest::SetUp();
        this->vpn->upstream_config.health_check_timeout = HEALTH_CHECK_TIMEOUT;

        uint16_t port = 0;
        this->listen_fd = tcp_listen(&port, RECEIVE_BUFFER_SIZE);
        ASSERT_GE(this->listen_fd, 0);
        ASSERT_NO_FATAL_FAILURE(this->connect_socket(port));
        this->conn = this->accept_connection(this->listen_fd);
        ASSERT_GE(this->conn, 0) << "the socket did not connect to the test endpoint";

        ASSERT_NO_FATAL_FAILURE(this->run_on_event_loop([this] {
            this->start_session();
        }));
        this->started_at = SteadyClock::now();
    }

    void TearDown() override {
        Http2UpstreamTest::TearDown();
        ::close(this->conn);
        ::close(this->listen_fd);
    }

    /** Check that the health check fails, but only after its timeout */
    void check_fails_after_timeout() {
        ASSERT_EQ(SERVER_EVENT_HEALTH_CHECK_ERROR, this->wait_server_event(5s));
        ASSERT_GE(this->last_server_event_at - this->started_at, HEALTH_CHECK_TIMEOUT);
    }

    /** Receive all the data, and check that the health check fails only after that */
    void check_fails_only_after_delivery() {
        std::vector<uint8_t> buffer(BYTES_PER_READ);
        SteadyClock::time_point delivered_at;
        for (size_t received = 0; received < DATA_SIZE;) {
            ASSERT_FALSE(this->wait_server_event(READ_INTERVAL).has_value()) << received;
            delivered_at = SteadyClock::now();
            ssize_t n = ::recv(this->conn, buffer.data(), buffer.size(), 0);
            ASSERT_GT(n, 0);
            received += n;
        }
        ASSERT_GT(delivered_at - this->started_at, 2 * HEALTH_CHECK_TIMEOUT);
        this->check_fails_after_timeout();
        ASSERT_LT(this->last_server_event_at - delivered_at, 2 * HEALTH_CHECK_TIMEOUT);
    }
};

#ifdef __linux__

// Check that a health check does not fail as long as the endpoint is receiving the data which was in the buffers
// of the client before the request: it could not have got the request yet
TEST_F(SilentEndpointTest, HealthCheckWaitsForDataInBuffers) {
    ASSERT_NO_FATAL_FAILURE(this->run_on_event_loop([this] {
        this->write_data(DATA_SIZE);
        this->issue_health_check(/*need_result*/ true);
    }));
    this->check_fails_only_after_delivery();
}

// The same, but the system has already taken the data
TEST_F(SilentEndpointTest, HealthCheckWaitsForDataInSystem) {
    ASSERT_NO_FATAL_FAILURE(this->run_on_event_loop([this] {
        this->write_data(DATA_SIZE);
    }));
    std::this_thread::sleep_for(100ms);
    ASSERT_NO_FATAL_FAILURE(this->run_on_event_loop([this] {
        this->issue_health_check(/*need_result*/ true);
    }));
    this->check_fails_only_after_delivery();
}

#endif // __linux__

// Check that a health check fails if the data sent before the request is not being delivered.
// The system of the endpoint takes some of the data at first, though the endpoint does not receive it.
TEST_F(SilentEndpointTest, HealthCheckFailsIfNothingIsDelivered) {
    ASSERT_NO_FATAL_FAILURE(this->run_on_event_loop([this] {
        this->write_data(DATA_SIZE);
        this->issue_health_check(/*need_result*/ true);
    }));
    this->check_fails_after_timeout();
}

// Check that a health check fails in time if the endpoint has got the request, but does not answer,
// though it goes on receiving the data sent after the request
TEST_F(SilentEndpointTest, HealthCheckFailsIfEndpointDoesNotAnswer) {
    ASSERT_NO_FATAL_FAILURE(this->run_on_event_loop([this] {
        this->write_data(1);
        this->issue_health_check(/*need_result*/ true);
    }));

    std::vector<uint8_t> buffer(BYTES_PER_READ);
    while (!this->wait_server_event(READ_INTERVAL).has_value()) {
        ASSERT_LT(SteadyClock::now() - this->started_at, 4 * HEALTH_CHECK_TIMEOUT);
        ASSERT_GT(::recv(this->conn, buffer.data(), buffer.size(), 0), 0);
        ASSERT_NO_FATAL_FAILURE(this->run_on_event_loop([this] {
            this->write_data(1);
        }));
    }
    this->check_fails_after_timeout();
    ASSERT_LT(this->last_server_event_at - this->started_at, 2 * HEALTH_CHECK_TIMEOUT);
}

// Check that if the result is not needed, only this connection to the endpoint is reported as lost
TEST_F(SilentEndpointTest, HealthCheckWithoutResult) {
    ASSERT_NO_FATAL_FAILURE(this->run_on_event_loop([this] {
        this->issue_health_check(/*need_result*/ false);
    }));
    ASSERT_EQ(SERVER_EVENT_ERROR, this->wait_server_event(5s));
}

#endif // _WIN32
