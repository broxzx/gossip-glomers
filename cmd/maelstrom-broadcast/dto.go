package main

type BroadcastBody struct {
	Type    string `json:"type"`
	Message int    `json:"message"`
}

type BulkBroadcastBody struct {
	Type     string `json:"type"`
	Messages []int  `json:"messages"`
}

type BroadcastResponse struct {
	Type string `json:"type"`
}

type BroadcastNodeResponse struct {
	Type     string `json:"type"`
	Messages []int  `json:"messages"`
}

type RpcReadResponse struct {
	Type     string `json:"type"`
	Messages []int  `json:"messages"`
}

type TopologyResponse struct {
	Type string `json:"type"`
}
