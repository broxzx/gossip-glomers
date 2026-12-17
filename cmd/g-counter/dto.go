package main

type AddRequest struct {
	Type  string `json:"type"`
	Delta int
}

type AddResponse struct {
	Type string `json:"type"`
}

type ReadRequest struct {
	Type string `json:"type"`
}

type ReadResponse struct {
	Type  string `json:"type"`
	Value int    `json:"value"`
}
