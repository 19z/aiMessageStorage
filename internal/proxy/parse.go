package proxy

import (
	"bytes"
	"encoding/json"
	"strings"
)

func fillParsedFields(record *TrainingRecord, path string, requestBytes, responseBytes []byte) {
	requestJSON := decodeJSON(requestBytes)
	responseJSON := decodeJSON(responseBytes)
	if responseJSON == nil {
		return
	}

	record.Model = stringValue(responseJSON["model"])
	record.Input = extractRequestInput(path, requestJSON)
	record.Reasoning = extractResponseReasoning(path, responseJSON)
	record.Output = extractResponseOutput(path, responseJSON)
	record.Tools = extractResponseTools(path, responseJSON)
	record.Usage = extractUsage(responseJSON)
	record.Error = extractError(responseJSON)
}

func decodeJSON(data []byte) map[string]any {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()

	var out map[string]any
	if err := decoder.Decode(&out); err != nil {
		return nil
	}
	return out
}

func extractRequestInput(path string, request map[string]any) any {
	if request == nil {
		return nil
	}
	switch normalizePath(path) {
	case "/v1/chat/completions":
		if value, ok := request["messages"]; ok {
			return value
		}
	case "/v1/completions":
		if value, ok := request["prompt"]; ok {
			return value
		}
	case "/v1/responses":
		if value, ok := request["input"]; ok {
			return value
		}
		if value, ok := request["messages"]; ok {
			return value
		}
	case "/v1/messages":
		if value, ok := request["messages"]; ok {
			return value
		}
	}
	return nil
}

func extractResponseReasoning(path string, response map[string]any) any {
	switch normalizePath(path) {
	case "/v1/responses":
		if output, ok := response["output"]; ok {
			return collectItemsByType(output, "reasoning", "summary")
		}
	case "/v1/messages":
		if content, ok := response["content"]; ok {
			return collectItemsByType(content, "thinking", "redacted_thinking")
		}
	case "/v1/chat/completions":
		if choices := arrayValue(response["choices"]); len(choices) > 0 {
			collected := make([]any, 0)
			for _, choice := range choices {
				choiceMap, ok := choice.(map[string]any)
				if !ok {
					continue
				}
				if message, ok := choiceMap["message"].(map[string]any); ok {
					if reasoning, ok := message["reasoning"]; ok {
						collected = append(collected, reasoning)
					}
				}
			}
			if len(collected) > 0 {
				return collected
			}
		}
	}
	return nil
}

func extractResponseOutput(path string, response map[string]any) any {
	switch normalizePath(path) {
	case "/v1/responses":
		if value, ok := response["output_text"]; ok {
			return value
		}
		if output, ok := response["output"]; ok {
			return collectOutputTexts(output)
		}
	case "/v1/messages":
		if content, ok := response["content"]; ok {
			return collectTexts(content, "text")
		}
	case "/v1/chat/completions":
		if choices := arrayValue(response["choices"]); len(choices) > 0 {
			collected := make([]string, 0)
			for _, choice := range choices {
				choiceMap, ok := choice.(map[string]any)
				if !ok {
					continue
				}
				if message, ok := choiceMap["message"].(map[string]any); ok {
					if content, ok := message["content"].(string); ok {
						collected = append(collected, content)
					}
				}
			}
			if len(collected) > 0 {
				return collected
			}
		}
	case "/v1/completions":
		if choices := arrayValue(response["choices"]); len(choices) > 0 {
			collected := make([]string, 0)
			for _, choice := range choices {
				choiceMap, ok := choice.(map[string]any)
				if !ok {
					continue
				}
				if text, ok := choiceMap["text"].(string); ok {
					collected = append(collected, text)
				}
			}
			if len(collected) > 0 {
				return collected
			}
		}
	}
	return nil
}

func extractResponseTools(path string, response map[string]any) any {
	switch normalizePath(path) {
	case "/v1/responses":
		if output, ok := response["output"]; ok {
			return collectItemsByType(output, "function_call", "tool_call", "web_search_call", "computer_call")
		}
	case "/v1/messages":
		if content, ok := response["content"]; ok {
			return collectItemsByType(content, "tool_use")
		}
	case "/v1/chat/completions":
		if choices := arrayValue(response["choices"]); len(choices) > 0 {
			collected := make([]any, 0)
			for _, choice := range choices {
				choiceMap, ok := choice.(map[string]any)
				if !ok {
					continue
				}
				if message, ok := choiceMap["message"].(map[string]any); ok {
					if toolCalls, ok := message["tool_calls"].([]any); ok {
						collected = append(collected, toolCalls...)
					}
				}
			}
			if len(collected) > 0 {
				return collected
			}
		}
	}
	return nil
}

func extractUsage(response map[string]any) any {
	return response["usage"]
}

func extractError(response map[string]any) any {
	return response["error"]
}

func normalizePath(path string) string {
	if index := strings.Index(path, "?"); index >= 0 {
		return path[:index]
	}
	return path
}

func stringValue(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	return ""
}

func arrayValue(value any) []any {
	items, ok := value.([]any)
	if !ok {
		return nil
	}
	return items
}

func collectItemsByType(value any, types ...string) []any {
	items := arrayValue(value)
	if len(items) == 0 {
		return nil
	}
	allowed := make(map[string]struct{}, len(types))
	for _, item := range types {
		allowed[item] = struct{}{}
	}

	collected := make([]any, 0)
	for _, entry := range items {
		item, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if itemType, ok := item["type"].(string); ok {
			if _, found := allowed[itemType]; found {
				collected = append(collected, item)
			}
		}
	}
	if len(collected) == 0 {
		return nil
	}
	return collected
}

func collectOutputTexts(value any) any {
	items := arrayValue(value)
	if len(items) == 0 {
		return nil
	}

	collected := make([]string, 0)
	for _, entry := range items {
		item, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if content, ok := item["content"].([]any); ok {
			for _, contentEntry := range content {
				part, ok := contentEntry.(map[string]any)
				if !ok {
					continue
				}
				if part["type"] == "output_text" {
					if text, ok := part["text"].(string); ok {
						collected = append(collected, text)
					}
				}
			}
		}
	}
	if len(collected) == 0 {
		return nil
	}
	return collected
}

func collectTexts(value any, expectedType string) []string {
	items := arrayValue(value)
	if len(items) == 0 {
		return nil
	}

	collected := make([]string, 0)
	for _, entry := range items {
		item, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if itemType, _ := item["type"].(string); itemType != expectedType {
			continue
		}
		if text, ok := item["text"].(string); ok {
			collected = append(collected, text)
		}
	}
	if len(collected) == 0 {
		return nil
	}
	return collected
}

func bufferedModeForPath(path string) string {
	switch normalizePath(path) {
	case "/v1/responses", "/v1/chat/completions", "/v1/completions", "/v1/messages":
		return "known_buffered_json"
	default:
		return "raw_only"
	}
}
