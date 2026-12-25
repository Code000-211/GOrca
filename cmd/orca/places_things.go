package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func parseCallerFromFlags(m map[string]string) map[string]any {
	if sid := strings.TrimSpace(m["caller-agent"]); sid != "" {
		return map[string]any{"kind": "sessionAgent", "sessionPlaceId": sid}
	}
	if pid := strings.TrimSpace(m["caller-person"]); pid != "" {
		return map[string]any{"kind": "person", "personId": pid}
	}
	return nil
}

func parsePayloadFlag(raw, markdown string) (map[string]any, error) {
	var out map[string]any
	if strings.TrimSpace(raw) != "" {
		if err := json.Unmarshal([]byte(raw), &out); err != nil {
			return nil, newCLIError("invalid_params", fmt.Sprintf("invalid --payload JSON: %v", err), ExitUsage, contracts.ErrInvalidParams)
		}
	}
	if markdown != "" {
		if out == nil {
			out = map[string]any{}
		}
		out["markdown"] = markdown
	}
	return out, nil
}

func dispatchDirectRPC(cfg ClientConfig, out OutputWriter, method string, params map[string]any) int {
	client := NewClient(cfg)
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	res, err := client.Call(ctx, method, params)
	if err != nil {
		return out.WriteError(err)
	}
	if err := out.WriteResult(res); err != nil {
		return out.WriteError(err)
	}
	return ExitOK
}

func runPlaces(args []string, cfg ClientConfig, out OutputWriter) int {
	sub := "tree"
	subArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = strings.ToLower(strings.TrimSpace(args[0]))
		subArgs = args[1:]
	}
	m, _, err := extractFlags(subArgs, []string{"id", "parent", "kind", "name", "description", "private", "caller-agent", "caller-person"})
	if err != nil {
		return out.WriteError(err)
	}
	params := map[string]any{}
	if caller := parseCallerFromFlags(m); caller != nil {
		params["caller"] = caller
	}

	switch sub {
	case "list":
		return dispatchDirectRPC(cfg, out, "places.list", params)
	case "tree":
		return dispatchDirectRPC(cfg, out, "places.tree", params)
	case "get":
		if m["id"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca places get --id <placeId>", ExitUsage, contracts.ErrInvalidParams))
		}
		params["id"] = m["id"]
		return dispatchDirectRPC(cfg, out, "places.get", params)
	case "create":
		if m["name"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca places create --name <name> [--parent place:global] [--kind project|worktree|session|custom] [--private true|false]", ExitUsage, contracts.ErrInvalidParams))
		}
		if m["id"] != "" {
			params["id"] = m["id"]
		}
		if m["parent"] != "" {
			params["parentId"] = m["parent"]
		}
		if m["kind"] != "" {
			params["kind"] = m["kind"]
		}
		params["name"] = m["name"]
		if m["description"] != "" {
			params["description"] = m["description"]
		}
		if m["private"] == "true" || m["private"] == "1" {
			params["isPrivate"] = true
		}
		return dispatchDirectRPC(cfg, out, "places.create", params)
	case "update":
		if m["id"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca places update --id <placeId> [--name <name>] [--description <desc>] [--private true|false]", ExitUsage, contracts.ErrInvalidParams))
		}
		params["id"] = m["id"]
		if m["name"] != "" {
			params["name"] = m["name"]
		}
		if m["description"] != "" {
			params["description"] = m["description"]
		}
		if m["private"] != "" {
			params["isPrivate"] = m["private"] == "true" || m["private"] == "1"
		}
		return dispatchDirectRPC(cfg, out, "places.update", params)
	case "move":
		if m["id"] == "" || m["parent"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca places move --id <placeId> --parent <newParentId>", ExitUsage, contracts.ErrInvalidParams))
		}
		params["id"] = m["id"]
		params["newParentId"] = m["parent"]
		return dispatchDirectRPC(cfg, out, "places.move", params)
	case "delete", "rm":
		if m["id"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca places delete --id <placeId>", ExitUsage, contracts.ErrInvalidParams))
		}
		params["id"] = m["id"]
		return dispatchDirectRPC(cfg, out, "places.delete", params)
	case "sync":
		return dispatchDirectRPC(cfg, out, "places.sync", nil)
	default:
		return out.WriteError(newCLIError("unknown_subcommand", fmt.Sprintf("unknown places subcommand %q (expected list|tree|get|create|update|move|delete|sync)", sub), ExitUsage, contracts.ErrInvalidParams))
	}
}

func runThings(args []string, cfg ClientConfig, out OutputWriter) int {
	sub := "resolve"
	subArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = strings.ToLower(strings.TrimSpace(args[0]))
		subArgs = args[1:]
	}
	m, _, err := extractFlags(subArgs, []string{
		"id", "place", "view-place", "target-place", "kind", "name", "description",
		"payload", "markdown", "include-disabled", "local-only", "caller-agent", "caller-person",
	})
	if err != nil {
		return out.WriteError(err)
	}
	params := map[string]any{}
	if caller := parseCallerFromFlags(m); caller != nil {
		params["caller"] = caller
	}

	switch sub {
	case "list", "resolve":
		if m["place"] != "" {
			params["placeId"] = m["place"]
		}
		if m["kind"] != "" {
			params["kind"] = m["kind"]
		}
		if m["include-disabled"] == "true" || m["include-disabled"] == "1" {
			params["includeDisabled"] = true
		}
		if m["local-only"] == "true" || m["local-only"] == "1" {
			params["localOnly"] = true
		}
		method := "things.resolve"
		if sub == "list" {
			method = "things.list"
		}
		return dispatchDirectRPC(cfg, out, method, params)
	case "get":
		if m["id"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca things get --id <thingId> [--view-place <placeId>]", ExitUsage, contracts.ErrInvalidParams))
		}
		params["id"] = m["id"]
		if vp := firstNonEmpty(m["view-place"], m["place"]); vp != "" {
			params["viewPlaceId"] = vp
		}
		return dispatchDirectRPC(cfg, out, "things.get", params)
	case "create":
		if m["kind"] == "" || m["name"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca things create --kind <kind> --name <name> [--place place:global] [--payload '<json>'] [--markdown '<text>']", ExitUsage, contracts.ErrInvalidParams))
		}
		payload, pErr := parsePayloadFlag(m["payload"], m["markdown"])
		if pErr != nil {
			return out.WriteError(pErr)
		}
		if m["id"] != "" {
			params["id"] = m["id"]
		}
		if m["place"] != "" {
			params["placeId"] = m["place"]
		}
		params["kind"] = m["kind"]
		params["name"] = m["name"]
		if m["description"] != "" {
			params["description"] = m["description"]
		}
		if payload != nil {
			params["payload"] = payload
		}
		return dispatchDirectRPC(cfg, out, "things.create", params)
	case "update":
		if m["id"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca things update --id <thingId> [--view-place <placeId>] [--name <name>] [--payload '<json>']", ExitUsage, contracts.ErrInvalidParams))
		}
		payload, pErr := parsePayloadFlag(m["payload"], m["markdown"])
		if pErr != nil {
			return out.WriteError(pErr)
		}
		params["id"] = m["id"]
		if vp := firstNonEmpty(m["view-place"], m["place"]); vp != "" {
			params["viewPlaceId"] = vp
		}
		if m["name"] != "" {
			params["name"] = m["name"]
		}
		if m["description"] != "" {
			params["description"] = m["description"]
		}
		if payload != nil {
			params["payload"] = payload
		}
		return dispatchDirectRPC(cfg, out, "things.update", params)
	case "move":
		target := firstNonEmpty(m["target-place"], m["place"])
		if m["id"] == "" || target == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca things move --id <thingId> --target-place <placeId>", ExitUsage, contracts.ErrInvalidParams))
		}
		params["id"] = m["id"]
		params["targetPlaceId"] = target
		return dispatchDirectRPC(cfg, out, "things.move", params)
	case "delete", "rm":
		if m["id"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca things delete --id <thingId>", ExitUsage, contracts.ErrInvalidParams))
		}
		params["id"] = m["id"]
		return dispatchDirectRPC(cfg, out, "things.delete", params)
	case "override":
		if m["id"] == "" || m["place"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca things override --id <thingId> --place <placeId> --payload '<json>'", ExitUsage, contracts.ErrInvalidParams))
		}
		payload, pErr := parsePayloadFlag(m["payload"], m["markdown"])
		if pErr != nil {
			return out.WriteError(pErr)
		}
		if payload == nil {
			payload = map[string]any{}
		}
		params["id"] = m["id"]
		params["placeId"] = m["place"]
		params["payload"] = payload
		return dispatchDirectRPC(cfg, out, "things.overrideHere", params)
	case "clear-override":
		if m["id"] == "" || m["place"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca things clear-override --id <thingId> --place <placeId>", ExitUsage, contracts.ErrInvalidParams))
		}
		params["id"] = m["id"]
		params["placeId"] = m["place"]
		return dispatchDirectRPC(cfg, out, "things.clearOverrideHere", params)
	case "disable":
		if m["id"] == "" || m["place"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca things disable --id <thingId> --place <placeId>", ExitUsage, contracts.ErrInvalidParams))
		}
		params["id"] = m["id"]
		params["placeId"] = m["place"]
		return dispatchDirectRPC(cfg, out, "things.disableHere", params)
	case "enable":
		if m["id"] == "" || m["place"] == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca things enable --id <thingId> --place <placeId>", ExitUsage, contracts.ErrInvalidParams))
		}
		params["id"] = m["id"]
		params["placeId"] = m["place"]
		return dispatchDirectRPC(cfg, out, "things.enableHere", params)
	default:
		return out.WriteError(newCLIError("unknown_subcommand", fmt.Sprintf("unknown things subcommand %q (expected list|resolve|get|create|update|move|delete|override|clear-override|disable|enable)", sub), ExitUsage, contracts.ErrInvalidParams))
	}
}

func runRoles(args []string, cfg ClientConfig, out OutputWriter) int {
	sub := "list"
	subArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = strings.ToLower(strings.TrimSpace(args[0]))
		subArgs = args[1:]
	}
	m, _, err := extractFlags(subArgs, []string{"place", "thing", "person", "role", "tick", "caller-agent", "caller-person"})
	if err != nil {
		return out.WriteError(err)
	}
	params := map[string]any{}
	if caller := parseCallerFromFlags(m); caller != nil {
		params["caller"] = caller
	}
	if m["place"] != "" {
		params["placeId"] = m["place"]
	}
	if m["thing"] != "" {
		params["thingId"] = m["thing"]
	}

	switch sub {
	case "list":
		return dispatchDirectRPC(cfg, out, "roles.list", params)
	case "grant":
		if m["person"] == "" || m["role"] == "" || (m["place"] == "" && m["thing"] == "") {
			return out.WriteError(newCLIError("invalid_params", "usage: orca roles grant --person <id> --role viewer|participant|editor|admin (--place <placeId>|--thing <thingId>)", ExitUsage, contracts.ErrInvalidParams))
		}
		params["personId"] = m["person"]
		params["role"] = m["role"]
		return dispatchDirectRPC(cfg, out, "roles.grant", params)
	case "revoke":
		if m["person"] == "" || (m["place"] == "" && m["thing"] == "") {
			return out.WriteError(newCLIError("invalid_params", "usage: orca roles revoke --person <id> (--place <placeId>|--thing <thingId>)", ExitUsage, contracts.ErrInvalidParams))
		}
		params["personId"] = m["person"]
		return dispatchDirectRPC(cfg, out, "roles.revoke", params)
	case "check":
		if m["tick"] != "" {
			params["tick"] = m["tick"]
		}
		return dispatchDirectRPC(cfg, out, "roles.check", params)
	default:
		return out.WriteError(newCLIError("unknown_subcommand", fmt.Sprintf("unknown roles subcommand %q (expected list|grant|revoke|check)", sub), ExitUsage, contracts.ErrInvalidParams))
	}
}
