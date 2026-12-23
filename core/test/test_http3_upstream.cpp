#include <gtest/gtest.h>

#ifdef DISABLE_HTTP3

TEST(Http3UpstreamTest, SkippedWithoutHttp3) {
    GTEST_SKIP() << "HTTP/3 is disabled in this build";
}

#else

#include <memory>
#include <optional>

#include <event2/util.h>

#include "common/logger.h"
#include "common/net_utils.h"
#include "common/socket_address.h"
#include "http3_upstream.h"
#include "net/network_manager.h"
#include "vpn/event_loop.h"
#include "vpn/internal/vpn_client.h"
#include "vpn/utils.h"

using namespace ag;

class Http3UpstreamTest : public testing::Test {
public:
    DeclPtr<VpnEventLoop, &vpn_event_loop_destroy> ev_loop{vpn_event_loop_create()};
    DeclPtr<VpnNetworkManager, &vpn_network_manager_destroy> network_manager{vpn_network_manager_get()};
    vpn_client::Parameters parameters = {
            .ev_loop = this->ev_loop.get(),
            .network_manager = this->network_manager.get(),
    };
    VpnClient vpn{this->parameters};
    std::unique_ptr<ServerUpstream> upstream;
    evutil_socket_t endpoint_fd = EVUTIL_INVALID_SOCKET;
    std::optional<ServerEvent> last_server_event;
    VpnError last_error = {};

    void SetUp() override {
        Logger::set_log_level(LOG_LEVEL_TRACE);

        // The endpoint receives everything and never answers
        endpoint_fd = socket(AF_INET, SOCK_DGRAM, 0);
        ASSERT_NE(EVUTIL_INVALID_SOCKET, endpoint_fd);
        SocketAddress any_port("127.0.0.1:0");
        ASSERT_EQ(0, bind(endpoint_fd, any_port.c_sockaddr(), any_port.c_socklen()));

        VpnEndpoint endpoint = {
                .address = *local_socket_address_from_fd(endpoint_fd).c_storage(),
                .name = "localhost",
        };
        vpn.upstream_config.endpoint = vpn_endpoint_clone(&endpoint);

        upstream = std::make_unique<Http3Upstream>(0, VpnUpstreamProtocolConfig{.type = VPN_UP_HTTP3});
        ASSERT_TRUE(upstream->init(&vpn, {server_handler, this}));
    }

    void TearDown() override {
        upstream.reset();
        if (endpoint_fd != EVUTIL_INVALID_SOCKET) {
            evutil_closesocket(endpoint_fd);
        }
    }

    static void server_handler(void *arg, ServerEvent what, void *data) {
        auto *self = (Http3UpstreamTest *) arg;
        self->last_server_event = what;
        if (what == SERVER_EVENT_ERROR) {
            self->last_error = ((ServerError *) data)->error;
        }
        vpn_event_loop_exit(self->ev_loop.get(), Millis{0});
    }

    /** Run the event loop until the upstream raises an event */
    void run_event_loop(Millis limit) {
        TaskId timeout_task_id = vpn_event_loop_schedule(this->ev_loop.get(),
                {
                        .arg = this->ev_loop.get(),
                        .action =
                                [](void *arg, TaskId) {
                                    vpn_event_loop_exit((VpnEventLoop *) arg, Millis{0});
                                },
                },
                limit);
        vpn_event_loop_run(this->ev_loop.get());
        vpn_event_loop_cancel(this->ev_loop.get(), timeout_task_id);
    }
};

// Check that opening a session takes no longer than it was given. The handshake is retransmitted in the meantime, and
// that must not prolong the time.
TEST_F(Http3UpstreamTest, GivesUpOnSilentEndpointInTime) {
    constexpr Millis TIMEOUT{1500};
    ASSERT_LT(TIMEOUT, vpn.upstream_config.timeout);

    auto start = SteadyClock::now();
    ASSERT_TRUE(upstream->open_session(TIMEOUT));
    run_event_loop(5 * TIMEOUT);
    auto elapsed = SteadyClock::now() - start;

    ASSERT_EQ(SERVER_EVENT_ERROR, last_server_event);
    ASSERT_EQ(ag::utils::AG_ETIMEDOUT, last_error.code);
    ASSERT_GE(elapsed, TIMEOUT - Millis{100});
    ASSERT_LT(elapsed, 2 * TIMEOUT);

    // The upstream can be used again
    last_server_event.reset();
    ASSERT_TRUE(upstream->open_session(TIMEOUT));
    run_event_loop(5 * TIMEOUT);
    ASSERT_EQ(SERVER_EVENT_ERROR, last_server_event);
}

#endif // DISABLE_HTTP3
