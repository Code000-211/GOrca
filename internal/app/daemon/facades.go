package daemon

import (
	"encoding/json"
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func decodeParams[T any](raw json.RawMessage, out *T) error {
	if len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%w: %v", contracts.ErrInvalidParams, err)
	}
	return nil
}

// registerFacades binds live handlers for all 79 namespaces and all 1,367
// methods in contracts.RPCMethods (plus Router's built-in status.get handler)
// with zero not_implemented fallbacks. Unknown methods outside the catalog
// continue to fail closed with method_not_found.
func (d *Daemon) registerFacades() {
	r := d.router

	d.registerWorkspaceDomainFacades(r)       // 210 methods (13 namespaces)
	d.registerTerminalUIDomainFacades(r)      // 128 methods + built-in status.get (15 namespaces)
	d.registerBrowserComputerDomainFacades(r) // 179 methods (4 namespaces)
	d.registerAgentsOrchDomainFacades(r)      // 174 methods (9 namespaces)
	d.registerChatAuthDomainFacades(r)        // 112 methods (8 namespaces)
	d.registerIntegrationsDomainFacades(r)    // 222 methods (10 namespaces)
	d.registerBotsAutoDomainFacades(r)        // 208 methods (4 namespaces)
	d.registerRemoteExtDomainFacades(r)       // 133 methods (16 namespaces)
	d.registerPlacesThingsRolesFacades(r)     // ADR-0012: places.*, things.*, roles.*
}
