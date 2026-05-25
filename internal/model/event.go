package model

type SearchEvent struct {
	Query     string `json:"query"`
	Timestamp int64  `json:"timestamp"`
	ClientID  string `json:"client_id,omitempty"`
	IP        string `json:"ip,omitempty"`
}

type QueryCount struct {
	Query string `json:"query"`
	Count int    `json:"count"`
}
