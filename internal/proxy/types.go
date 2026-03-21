package proxy

type TrainingRecord struct {
	RequestTime             string              `json:"request_time"`
	Method                  string              `json:"method"`
	Endpoint                string              `json:"endpoint"`
	StatusCode              int                 `json:"status_code"`
	Stream                  bool                `json:"stream"`
	Model                   string              `json:"model,omitempty"`
	Input                   any                 `json:"input"`
	Reasoning               any                 `json:"reasoning"`
	Output                  any                 `json:"output"`
	Tools                   any                 `json:"tools"`
	Usage                   any                 `json:"usage"`
	FirstTokenMS            *float64            `json:"first_token_ms"`
	TotalMS                 float64             `json:"total_ms"`
	TokensPerSecond         *float64            `json:"tokens_per_second"`
	RequestHeaders          map[string][]string `json:"request_headers"`
	ResponseHeaders         map[string][]string `json:"response_headers,omitempty"`
	RawRequestBody          *string             `json:"raw_request_body,omitempty"`
	RawRequestBodyBase64    string              `json:"raw_request_body_base64,omitempty"`
	RawRequestBodyEncoding  string              `json:"raw_request_body_encoding,omitempty"`
	RawResponseBody         *string             `json:"raw_response_body,omitempty"`
	RawResponseBodyBase64   string              `json:"raw_response_body_base64,omitempty"`
	RawResponseBodyEncoding string              `json:"raw_response_body_encoding,omitempty"`
	Error                   any                 `json:"error"`
	Meta                    RecordMeta          `json:"meta"`
}

type RecordMeta struct {
	UpstreamBaseURL       string `json:"upstream_base_url"`
	ResponseContentType   string `json:"response_content_type,omitempty"`
	RequestContentType    string `json:"request_content_type,omitempty"`
	CapturedRequestBytes  int    `json:"captured_request_bytes"`
	CapturedResponseBytes int    `json:"captured_response_bytes"`
	RequestBodyTruncated  bool   `json:"request_body_truncated"`
	ResponseBodyTruncated bool   `json:"response_body_truncated"`
	CompletedAt           string `json:"completed_at"`
	DurationSource        string `json:"duration_source"`
	ParsingMode           string `json:"parsing_mode"`
}

type bodyCapture struct {
	Text      *string
	Base64    string
	Encoding  string
	Truncated bool
}

type streamCapture struct {
	Raw             []byte
	ParsedInput     any
	ParsedReasoning any
	ParsedOutput    any
	ParsedTools     any
	ParsedUsage     any
	ParsedError     any
	Model           string
	FirstTokenMS    *float64
	ParsingMode     string
	responseState   openAIResponseState
	chatState       openAIChatState
	anthropicState  anthropicState
}
