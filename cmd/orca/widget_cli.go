package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"

	"github.com/Code000-211/GORCA/internal/contracts"
)

var widgetSlugRe = regexp.MustCompile(`[^a-z0-9_-]+`)

func normalizeWidgetID(raw string) (slug string, thingID string) {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, "thing:widget:")
	s = strings.ToLower(s)
	s = widgetSlugRe.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-_")
	if s == "" {
		s = "custom"
	}
	return s, "thing:widget:" + s
}

func widgetDataThingID(raw string) string {
	slug, _ := normalizeWidgetID(raw)
	return "thing:widget-data:" + slug
}

func normalizeWidgetSlot(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "", "top-right", "topright", "header-right":
		return "top-right"
	case "top-left", "topleft", "header-left":
		return "top-left"
	case "bottom-right", "bottomright":
		return "bottom-right"
	case "bottom-left", "bottomleft":
		return "bottom-left"
	case "panel", "right-panel", "drawer":
		return "panel"
	default:
		return "top-right"
	}
}

func runWidget(args []string, cfg ClientConfig, stdin io.Reader, out OutputWriter) int {
	sub := "list"
	subArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = strings.ToLower(strings.TrimSpace(args[0]))
		subArgs = args[1:]
	}

	switch sub {
	case "create", "upsert", "set":
		m, _, err := extractFlags(subArgs, []string{
			"id", "name", "description", "place", "slot", "icon", "badge",
			"width", "height", "default-open", "mode", "html", "html-file", "data",
			"caller-agent", "caller-person",
		})
		if err != nil {
			return out.WriteError(err)
		}
		name := strings.TrimSpace(m["name"])
		if name == "" {
			return out.WriteError(newCLIError(
				"invalid_params",
				"usage: orca widget create --name <name> [--id <slug>] [--slot top-right|top-left|bottom-right|bottom-left|panel] [--place place:global] [--icon <emoji>] [--badge <text>] [--width 320] [--height 380] [--default-open true|false] [--html '<html>...' | --html-file <path|->] [--data '<json>']",
				ExitUsage,
				contracts.ErrInvalidParams,
			))
		}
		htmlContent := m["html"]
		if htmlFile := strings.TrimSpace(m["html-file"]); htmlFile != "" {
			var raw []byte
			var rErr error
			if htmlFile == "-" {
				raw, rErr = io.ReadAll(stdin)
			} else {
				raw, rErr = os.ReadFile(htmlFile)
			}
			if rErr != nil {
				return out.WriteError(newCLIError("io_error", fmt.Sprintf("read --html-file: %v", rErr), ExitError, rErr))
			}
			htmlContent = string(raw)
		}
		if strings.TrimSpace(htmlContent) == "" {
			return out.WriteError(newCLIError("invalid_params", "either --html or --html-file is required", ExitUsage, contracts.ErrInvalidParams))
		}

		idSeed := firstNonEmpty(m["id"], name)
		slug, thingID := normalizeWidgetID(idSeed)
		slot := normalizeWidgetSlot(m["slot"])
		placeID := firstNonEmpty(strings.TrimSpace(m["place"]), "place:global")
		icon := firstNonEmpty(strings.TrimSpace(m["icon"]), "🧩")
		badge := strings.TrimSpace(m["badge"])
		mode := firstNonEmpty(strings.ToLower(strings.TrimSpace(m["mode"])), "popover")

		width := 340
		if wStr := strings.TrimSpace(m["width"]); wStr != "" {
			if w, err := strconv.Atoi(wStr); err == nil && w >= 180 && w <= 1200 {
				width = w
			}
		}
		height := 400
		if hStr := strings.TrimSpace(m["height"]); hStr != "" {
			if h, err := strconv.Atoi(hStr); err == nil && h >= 120 && h <= 1000 {
				height = h
			}
		}
		defaultOpen := true
		if doStr := strings.ToLower(strings.TrimSpace(m["default-open"])); doStr != "" {
			defaultOpen = doStr == "true" || doStr == "1" || doStr == "yes"
		}

		payload := map[string]any{
			"type":        "widget",
			"widgetId":    slug,
			"slot":        slot,
			"icon":        icon,
			"badge":       badge,
			"mode":        mode,
			"width":       width,
			"height":      height,
			"defaultOpen": defaultOpen,
			"html":        htmlContent,
		}

		client := NewClient(cfg)
		ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer cancel()

		caller := parseCallerFromFlags(m)
		createParams := map[string]any{
			"id":          thingID,
			"placeId":     placeID,
			"kind":        "pluginThing",
			"name":        name,
			"description": firstNonEmpty(m["description"], fmt.Sprintf("Dynamic Orca widget (%s)", slot)),
			"payload":     payload,
		}
		if caller != nil {
			createParams["caller"] = caller
		}

		res, err := client.Call(ctx, "things.create", createParams)
		if err != nil {
			// Idempotent upsert: if the widget already exists, update it in place!
			updateParams := map[string]any{
				"id":          thingID,
				"viewPlaceId": placeID,
				"name":        name,
				"description": firstNonEmpty(m["description"], fmt.Sprintf("Dynamic Orca widget (%s)", slot)),
				"payload":     payload,
			}
			if caller != nil {
				updateParams["caller"] = caller
			}
			res2, err2 := client.Call(ctx, "things.update", updateParams)
			if err2 != nil {
				return out.WriteError(err)
			}
			res = res2
		}

		// Optional initial data seed into persistent widget-data Thing
		if dataRaw := strings.TrimSpace(m["data"]); dataRaw != "" {
			var stateData map[string]any
			if err := json.Unmarshal([]byte(dataRaw), &stateData); err != nil {
				return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid --data JSON: %v", err), ExitUsage, contracts.ErrInvalidParams))
			}
			if err := upsertWidgetStateRPC(ctx, client, slug, placeID, stateData, caller); err != nil {
				return out.WriteError(err)
			}
		}

		if err := out.WriteResult(res); err != nil {
			return out.WriteError(err)
		}
		return ExitOK

	case "list":
		m, _, err := extractFlags(subArgs, []string{"place", "caller-agent", "caller-person"})
		if err != nil {
			return out.WriteError(err)
		}
		params := map[string]any{
			"placeId": firstNonEmpty(strings.TrimSpace(m["place"]), "place:global"),
			"kind":    "pluginThing",
		}
		if caller := parseCallerFromFlags(m); caller != nil {
			params["caller"] = caller
		}
		client := NewClient(cfg)
		ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer cancel()
		rawRes, err := client.Call(ctx, "things.resolve", params)
		if err != nil {
			return out.WriteError(err)
		}
		// Filter to payload.type == "widget"
		widgets := []any{}
		var rm map[string]any
		if json.Unmarshal(rawRes, &rm) == nil {
			if list, ok := rm["things"].([]any); ok {
				for _, item := range list {
					im, _ := item.(map[string]any)
					ep, _ := im["effectivePayload"].(map[string]any)
					if ep == nil {
						if th, ok := im["thing"].(map[string]any); ok {
							ep, _ = th["payload"].(map[string]any)
						}
					}
					if ep != nil && ep["type"] == "widget" {
						widgets = append(widgets, item)
					}
				}
			}
		}
		if err := out.WriteResult(map[string]any{"placeId": params["placeId"], "widgets": widgets, "count": len(widgets)}); err != nil {
			return out.WriteError(err)
		}
		return ExitOK

	case "remove", "delete", "rm":
		m, _, err := extractFlags(subArgs, []string{"id", "caller-agent", "caller-person"})
		if err != nil {
			return out.WriteError(err)
		}
		if strings.TrimSpace(m["id"]) == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca widget remove --id <widgetId>", ExitUsage, contracts.ErrInvalidParams))
		}
		_, thingID := normalizeWidgetID(m["id"])
		params := map[string]any{"id": thingID}
		if caller := parseCallerFromFlags(m); caller != nil {
			params["caller"] = caller
		}
		return dispatchDirectRPC(cfg, out, "things.delete", params)

	case "state":
		action := "get"
		stateArgs := subArgs
		if len(subArgs) > 0 && !strings.HasPrefix(subArgs[0], "-") {
			action = strings.ToLower(strings.TrimSpace(subArgs[0]))
			stateArgs = subArgs[1:]
		}
		m, _, err := extractFlags(stateArgs, []string{"id", "place", "data", "data-file", "caller-agent", "caller-person"})
		if err != nil {
			return out.WriteError(err)
		}
		if strings.TrimSpace(m["id"]) == "" {
			return out.WriteError(newCLIError("invalid_params", "usage: orca widget state <get|set> --id <widgetId> [--place place:global] [--data '<json>' | --data-file <path|->]", ExitUsage, contracts.ErrInvalidParams))
		}
		slug, _ := normalizeWidgetID(m["id"])
		dataID := widgetDataThingID(slug)
		placeID := firstNonEmpty(strings.TrimSpace(m["place"]), "place:global")
		caller := parseCallerFromFlags(m)

		client := NewClient(cfg)
		ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer cancel()

		switch action {
		case "get":
			params := map[string]any{"id": dataID, "viewPlaceId": placeID}
			if caller != nil {
				params["caller"] = caller
			}
			res, err := client.Call(ctx, "things.get", params)
			if err != nil {
				// Return empty state if not created yet
				if wErr := out.WriteResult(map[string]any{"widgetId": slug, "thingId": dataID, "state": map[string]any{}}); wErr != nil {
					return out.WriteError(wErr)
				}
				return ExitOK
			}
			state := map[string]any{}
			var rm map[string]any
			if json.Unmarshal(res, &rm) == nil {
				if th, ok := rm["thing"].(map[string]any); ok {
					if pl, ok := th["payload"].(map[string]any); ok {
						if st, ok := pl["state"].(map[string]any); ok {
							state = st
						}
					}
				}
			}
			if wErr := out.WriteResult(map[string]any{"widgetId": slug, "thingId": dataID, "state": state}); wErr != nil {
				return out.WriteError(wErr)
			}
			return ExitOK

		case "set":
			dataRaw := strings.TrimSpace(m["data"])
			if df := strings.TrimSpace(m["data-file"]); df != "" {
				var raw []byte
				var rErr error
				if df == "-" {
					raw, rErr = io.ReadAll(stdin)
				} else {
					raw, rErr = os.ReadFile(df)
				}
				if rErr != nil {
					return out.WriteError(newCLIError("io_error", fmt.Sprintf("read --data-file: %v", rErr), ExitError, rErr))
				}
				dataRaw = strings.TrimSpace(string(raw))
			}
			if dataRaw == "" {
				return out.WriteError(newCLIError("invalid_params", "either --data or --data-file is required", ExitUsage, contracts.ErrInvalidParams))
			}
			var stateData map[string]any
			if err := json.Unmarshal([]byte(dataRaw), &stateData); err != nil {
				return out.WriteError(newCLIError("invalid_params", fmt.Sprintf("invalid state JSON: %v", err), ExitUsage, contracts.ErrInvalidParams))
			}
			if err := upsertWidgetStateRPC(ctx, client, slug, placeID, stateData, caller); err != nil {
				return out.WriteError(err)
			}
			if wErr := out.WriteResult(map[string]any{"ok": true, "widgetId": slug, "thingId": dataID, "state": stateData}); wErr != nil {
				return out.WriteError(wErr)
			}
			return ExitOK

		default:
			return out.WriteError(newCLIError("unknown_subcommand", fmt.Sprintf("unknown widget state action %q (expected get|set)", action), ExitUsage, contracts.ErrInvalidParams))
		}

	default:
		return out.WriteError(newCLIError("unknown_subcommand", fmt.Sprintf("unknown widget subcommand %q (expected create|list|remove|state)", sub), ExitUsage, contracts.ErrInvalidParams))
	}
}

func upsertWidgetStateRPC(ctx context.Context, client *Client, slug, placeID string, stateData map[string]any, caller map[string]any) error {
	dataID := widgetDataThingID(slug)
	payload := map[string]any{
		"type":     "widget-data",
		"widgetId": slug,
		"state":    stateData,
	}
	createParams := map[string]any{
		"id":          dataID,
		"placeId":     placeID,
		"kind":        "pluginThing",
		"name":        "Widget Data: " + slug,
		"description": "Persistent state for widget " + slug,
		"payload":     payload,
	}
	if caller != nil {
		createParams["caller"] = caller
	}
	if _, err := client.Call(ctx, "things.create", createParams); err != nil {
		updateParams := map[string]any{
			"id":          dataID,
			"viewPlaceId": placeID,
			"payload":     payload,
		}
		if caller != nil {
			updateParams["caller"] = caller
		}
		if _, err2 := client.Call(ctx, "things.update", updateParams); err2 != nil {
			return err
		}
	}
	return nil
}
