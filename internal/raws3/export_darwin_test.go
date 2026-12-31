package raws3

// The native removal integration test imports nativeevict, which itself imports raws3.
var (
	EncryptedStoreForTest = encryptedStore
	PutHistoryFileForTest = putHistoryFile
)
