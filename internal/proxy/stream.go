package proxy

import (
	"bytes"
	"encoding/json"
	"sort"
	"strings"
	"time"
)

type openAIResponseState struct {
	OutputText strings.Builder
	Reasoning  strings.Builder
	Tools      []any
}

type openAIChatState struct {
	Content strings.Builder
	Tools   map[int]map[string]any
}

type anthropicState struct {
	Output   strings.Builder
	Thinking strings.Builder
	Tools    []any
}

func newStreamCapture(path string) *streamCapture {
	return &streamCapture{
		ParsingMode: streamModeForPath(path),
	}
}

func (s *streamCapture) AppendRaw(chunk []byte, maxBytes int) {
	if len(s.Raw) >= maxBytes {
		return
	}
	remaining := maxBytes - len(s.Raw)
	if len(chunk) > remaining {
		s.Raw = append(s.Raw, chunk[:remaining]...)
		return
	}
	s.Raw = append(s.Raw, chunk...)
}

func (s *streamCapture) MarkFirstToken(start time.Time) {
	if s.FirstTokenMS != nil {
		return
	}
	ms := float64(time.Since(start).Milliseconds())
	s.FirstTokenMS = &ms
}

func (s *streamCapture) ProcessChunk(path string, chunk []byte) {
	lines := bytes.Split(chunk, []byte{'\n'})
	for _, line := range lines {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		if bytes.Equal(payload, []byte("[DONE]")) {
			continue
		}

		var event map[string]any
		decoder := json.NewDecoder(bytes.NewReader(payload))
		decoder.UseNumber()
		if err := decoder.Decode(&event); err != nil {
			continue
		}

		switch normalizePath(path) {
		case "/v1/responses":
			s.processResponsesEvent(event)
		case "/v1/chat/completions", "/v1/completions":
			s.processChatCompletionEvent(event)
		case "/v1/messages":
			s.processAnthropicEvent(event)
		default:
			if usage, ok := event["usage"]; ok {
				s.ParsedUsage = usage
			}
			if errValue, ok := event["error"]; ok {
				s.ParsedError = mergeErrors(s.ParsedError, errValue)
			}
			if s.Model == "" {
				s.Model = stringValue(event["model"])
			}
		}
	}
}

func (s *streamCapture) processResponsesEvent(event map[string]any) {
	if s.Model == "" {
		s.Model = stringValue(event["model"])
	}
	if eventType, _ := event["type"].(string); eventType == "" {
		return
	}

	switch event["type"] {
	case "response.created":
		if response, ok := event["response"].(map[string]any); ok {
			if s.Model == "" {
				s.Model = stringValue(response["model"])
			}
			if usage, ok := response["usage"]; ok {
				s.ParsedUsage = usage
			}
		}
	case "response.output_text.delta":
		if delta, ok := event["delta"].(string); ok {
			s.responseState.OutputText.WriteString(delta)
		}
	case "response.reasoning.delta", "response.reasoning_summary_text.delta":
		if delta, ok := event["delta"].(string); ok {
			s.responseState.Reasoning.WriteString(delta)
		}
	case "response.completed":
		if response, ok := event["response"].(map[string]any); ok {
			if usage, ok := response["usage"]; ok {
				s.ParsedUsage = usage
			}
			if s.Model == "" {
				s.Model = stringValue(response["model"])
			}
		}
	case "response.error":
		if errValue, ok := event["error"]; ok {
			s.ParsedError = mergeErrors(s.ParsedError, errValue)
		}
	default:
		typeName := stringValue(event["type"])
		if strings.Contains(typeName, "function_call") || strings.Contains(typeName, "tool_call") {
			s.responseState.Tools = append(s.responseState.Tools, event)
		}
	}

	if s.responseState.OutputText.Len() > 0 {
		s.ParsedOutput = []string{s.responseState.OutputText.String()}
	}
	if s.responseState.Reasoning.Len() > 0 {
		s.ParsedReasoning = []string{s.responseState.Reasoning.String()}
	}
	if len(s.responseState.Tools) > 0 {
		s.ParsedTools = s.responseState.Tools
	}
}

func (s *streamCapture) processChatCompletionEvent(event map[string]any) {
	if s.chatState.Tools == nil {
		s.chatState.Tools = make(map[int]map[string]any)
	}
	if s.Model == "" {
		s.Model = stringValue(event["model"])
	}
	if usage, ok := event["usage"]; ok {
		s.ParsedUsage = usage
	}
	if errValue, ok := event["error"]; ok {
		s.ParsedError = mergeErrors(s.ParsedError, errValue)
	}

	choices, ok := event["choices"].([]any)
	if !ok {
		return
	}
	for _, entry := range choices {
		choice, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		delta, _ := choice["delta"].(map[string]any)
		if content, ok := delta["content"].(string); ok {
			s.chatState.Content.WriteString(content)
		}
		if toolCalls, ok := delta["tool_calls"].([]any); ok {
			for _, toolEntry := range toolCalls {
				toolCall, ok := toolEntry.(map[string]any)
				if !ok {
					continue
				}
				index, _ := coerceInt64(toolCall["index"])
				current := s.chatState.Tools[int(index)]
				if current == nil {
					current = map[string]any{}
					s.chatState.Tools[int(index)] = current
				}
				mergeMap(current, toolCall)
				if functionValue, ok := toolCall["function"].(map[string]any); ok {
					target, _ := current["function"].(map[string]any)
					if target == nil {
						target = map[string]any{}
						current["function"] = target
					}
					mergeMap(target, functionValue)
				}
			}
		}
	}

	if s.chatState.Content.Len() > 0 {
		s.ParsedOutput = []string{s.chatState.Content.String()}
	}
	if len(s.chatState.Tools) > 0 {
		keys := make([]int, 0, len(s.chatState.Tools))
		for index := range s.chatState.Tools {
			keys = append(keys, index)
		}
		sort.Ints(keys)
		out := make([]any, 0, len(keys))
		for _, index := range keys {
			out = append(out, s.chatState.Tools[index])
		}
		if len(out) > 0 {
			s.ParsedTools = out
		}
	}
}

func (s *streamCapture) processAnthropicEvent(event map[string]any) {
	eventType, _ := event["type"].(string)
	if eventType == "" {
		return
	}

	if message, ok := event["message"].(map[string]any); ok && s.Model == "" {
		s.Model = stringValue(message["model"])
	}
	if usage, ok := event["usage"]; ok {
		s.ParsedUsage = usage
	}
	if errValue, ok := event["error"]; ok {
		s.ParsedError = mergeErrors(s.ParsedError, errValue)
	}

	switch eventType {
	case "content_block_delta":
		delta, _ := event["delta"].(map[string]any)
		switch delta["type"] {
		case "text_delta":
			if text, ok := delta["text"].(string); ok {
				s.anthropicState.Output.WriteString(text)
			}
		case "thinking_delta":
			if thinking, ok := delta["thinking"].(string); ok {
				s.anthropicState.Thinking.WriteString(thinking)
			}
		case "input_json_delta":
			s.anthropicState.Tools = append(s.anthropicState.Tools, map[string]any{
				"type":  "tool_use_delta",
				"delta": delta,
			})
		}
	case "content_block_start":
		if block, ok := event["content_block"].(map[string]any); ok {
			if block["type"] == "tool_use" {
				s.anthropicState.Tools = append(s.anthropicState.Tools, block)
			}
		}
	case "message_start":
		if message, ok := event["message"].(map[string]any); ok {
			s.Model = stringValue(message["model"])
		}
	}

	if s.anthropicState.Output.Len() > 0 {
		s.ParsedOutput = []string{s.anthropicState.Output.String()}
	}
	if s.anthropicState.Thinking.Len() > 0 {
		s.ParsedReasoning = []string{s.anthropicState.Thinking.String()}
	}
	if len(s.anthropicState.Tools) > 0 {
		s.ParsedTools = s.anthropicState.Tools
	}
}

func streamModeForPath(path string) string {
	switch normalizePath(path) {
	case "/v1/responses":
		return "openai_responses_sse"
	case "/v1/chat/completions", "/v1/completions":
		return "openai_chat_sse"
	case "/v1/messages":
		return "anthropic_messages_sse"
	default:
		return "raw_stream"
	}
}

func mergeMap(dst, src map[string]any) {
	for key, value := range src {
		if key == "function" {
			continue
		}
		if current, ok := dst[key].(string); ok {
			if incoming, ok := value.(string); ok {
				dst[key] = current + incoming
				continue
			}
		}
		dst[key] = value
	}
}
