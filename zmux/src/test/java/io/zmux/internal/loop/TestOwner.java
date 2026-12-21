package io.zmux.internal.loop;

import io.zmux.ZmuxConfig;
import io.zmux.internal.core.CoreConfig;

/** An endpoint without a host API: its sessions take the default configuration. */
class TestOwner implements ListenerHub.Owner {
    @Override public SessionPlan plan() {
        return new SessionPlan() {
            @Override public ZmuxConfig config() { return ZmuxConfig.defaults(); }
            @Override public CoreConfig settings() { return CoreConfig.builder().role(CoreConfig.Role.RESPONDER).transportRole(CoreConfig.Role.RESPONDER).build(); }
            @Override public CoreConfig funded(CoreConfig settings) { return settings; }
            @Override public DriverHooks hooks() { return DriverHooks.NONE; }
        };
    }
    @Override public DriverHooks hooks() { return DriverHooks.NONE; }
    @Override public void started(SessionRuntime session, String protocol, SessionBootstrap boot) {}
}
