package api

// TableThroughputModeSummary mirrors BillingModeSummary in a
// TableDescription. The service sends it; the SDK model does not have it
// (testdata/sdkgen, beyondSDK).
type TableThroughputModeSummary struct {
	TableThroughputMode               *BillingMode `json:"TableThroughputMode,omitzero"`
	LastUpdateToPayPerRequestDateTime *Timestamp   `json:"LastUpdateToPayPerRequestDateTime,omitzero"`
}
