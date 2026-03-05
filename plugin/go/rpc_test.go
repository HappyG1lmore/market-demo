package main

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/canopy-network/go-plugin/contract"
	"github.com/canopy-network/go-plugin/crypto"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"golang.org/x/net/websocket"
)

// Pre-funded account address prefix — this account has tokens from genesis/mining.
// Retrieve the full address by listing keystore or use the known address.
const fundedAccountPrefix = "851"

// TestPredictionMarketFullFlow tests the complete prediction market lifecycle:
// 1. Fund accounts using send from the pre-funded 851... account
// 2. Create a prediction market
// 3. Two users buy shares (YES and NO)
// 4. Creator resolves market with YES outcome
// 5. Verify payouts: YES bettor gains, NO bettor unchanged
// 6. Negative: buy shares on resolved market should fail
// 7. Negative: non-creator resolve should fail
func TestPredictionMarketFullFlow(t *testing.T) {
	queryRPCURL := "http://localhost:50002"
	adminRPCURL := "http://localhost:50003"
	networkID := uint64(1)
	chainID := uint64(1)
	testPassword := "test"
	fee := uint64(10000)

	// Step 1: Find the funded 851... account and create test accounts
	t.Log("Step 1: Setting up accounts...")

	fundedAddr, err := findKeystoreAddress(adminRPCURL, fundedAccountPrefix, testPassword)
	if err != nil {
		t.Fatalf("Failed to find funded account starting with %s: %v", fundedAccountPrefix, err)
	}
	fundedKey, err := keystoreGetKey(adminRPCURL, fundedAddr, testPassword)
	if err != nil {
		t.Fatalf("Failed to get funded account key: %v", err)
	}
	t.Logf("Funded account: %s", fundedAddr)

	fundedBal, _ := getAccountBalance(queryRPCURL, fundedAddr)
	t.Logf("Funded account balance: %d", fundedBal)
	if fundedBal == 0 {
		t.Fatal("Funded account has zero balance — cannot proceed")
	}

	creatorAddr, creatorKey, err := getOrCreateKey(adminRPCURL, "test_creator", testPassword)
	if err != nil {
		t.Fatalf("Failed to get/create creator key: %v", err)
	}
	yesBettorAddr, yesBettorKey, err := getOrCreateKey(adminRPCURL, "test_yes_bettor", testPassword)
	if err != nil {
		t.Fatalf("Failed to get/create YES bettor key: %v", err)
	}
	noBettorAddr, noBettorKey, err := getOrCreateKey(adminRPCURL, "test_no_bettor", testPassword)
	if err != nil {
		t.Fatalf("Failed to get/create NO bettor key: %v", err)
	}

	t.Logf("Creator: %s", creatorAddr)
	t.Logf("YES bettor: %s", yesBettorAddr)
	t.Logf("NO bettor: %s", noBettorAddr)

	// Step 2: Fund test accounts only if their balance is too low
	t.Log("Step 2: Checking and funding test accounts...")

	minBalance := uint64(100000) // minimum needed for fees + bets
	for _, addr := range []string{creatorAddr, yesBettorAddr, noBettorAddr} {
		bal, _ := getAccountBalance(queryRPCURL, addr)
		if bal >= minBalance {
			t.Logf("Account %s already has %d, skipping fund", addr, bal)
			continue
		}
		height, _ := getHeight(queryRPCURL)
		txHash, err := sendSendTx(queryRPCURL, fundedKey, fundedAddr, addr, minBalance-bal, fee, networkID, chainID, height)
		if err != nil {
			t.Fatalf("Failed to fund %s: %v", addr, err)
		}
		included, err := waitForTxInclusion(queryRPCURL, fundedAddr, txHash, 30*time.Second)
		if err != nil || !included {
			t.Fatalf("Fund tx for %s not included: %v", addr, err)
		}
	}

	bal1, _ := getAccountBalance(queryRPCURL, creatorAddr)
	bal2, _ := getAccountBalance(queryRPCURL, yesBettorAddr)
	bal3, _ := getAccountBalance(queryRPCURL, noBettorAddr)
	t.Logf("Balances — creator: %d, YES bettor: %d, NO bettor: %d", bal1, bal2, bal3)

	// Record baseline failed tx counts (accounts may have failures from previous runs)
	baselineFailedCreator, _ := checkTxNotFailed(queryRPCURL, creatorAddr)
	baselineFailedYes, _ := checkTxNotFailed(queryRPCURL, yesBettorAddr)
	baselineFailedNo, _ := checkTxNotFailed(queryRPCURL, noBettorAddr)

	// Step 3: Create a prediction market (unique question per run to avoid ID collisions)
	t.Log("Step 3: Creating prediction market...")

	marketQuestion := fmt.Sprintf("Will BTC hit 100k? [%d]", time.Now().UnixMicro())
	height, _ := getHeight(queryRPCURL)
	createTxHash, err := sendCreateMarketTx(queryRPCURL, creatorKey, creatorAddr, marketQuestion, fee, networkID, chainID, height)
	if err != nil {
		t.Fatalf("Failed to create market: %v", err)
	}
	included, err := waitForTxInclusion(queryRPCURL, creatorAddr, createTxHash, 30*time.Second)
	if err != nil || !included {
		t.Fatalf("Create market tx not included: %v", err)
	}
	failedCount, _ := checkTxNotFailed(queryRPCURL, creatorAddr)
	if failedCount > baselineFailedCreator {
		t.Fatalf("Creator has %d new failed transactions after create_market", failedCount-baselineFailedCreator)
	}
	t.Logf("Market created: %s", createTxHash)

	// Discover the market ID by reading markets from WebSocket end_block
	marketId, err := findMarketIdByQuestion(marketQuestion, creatorAddr)
	if err != nil {
		t.Fatalf("Failed to find market ID: %v", err)
	}
	t.Logf("Discovered market ID: %d", marketId)

	// Step 4: YES bettor buys shares
	t.Log("Step 4: YES bettor buying shares...")

	yesBetAmount := uint64(1000)
	height, _ = getHeight(queryRPCURL)
	yesTxHash, err := sendBuySharesTx(queryRPCURL, yesBettorKey, yesBettorAddr, marketId, true, yesBetAmount, fee, networkID, chainID, height)
	if err != nil {
		t.Fatalf("Failed to buy YES shares: %v", err)
	}
	included, err = waitForTxInclusion(queryRPCURL, yesBettorAddr, yesTxHash, 30*time.Second)
	if err != nil || !included {
		t.Fatalf("Buy YES shares tx not included: %v", err)
	}
	failedCount, _ = checkTxNotFailed(queryRPCURL, yesBettorAddr)
	if failedCount > baselineFailedYes {
		t.Fatalf("YES bettor has %d new failed transactions", failedCount-baselineFailedYes)
	}
	t.Logf("YES shares bought: %s", yesTxHash)

	// Step 5: NO bettor buys shares
	t.Log("Step 5: NO bettor buying shares...")

	noBetAmount := uint64(500)
	height, _ = getHeight(queryRPCURL)
	noTxHash, err := sendBuySharesTx(queryRPCURL, noBettorKey, noBettorAddr, marketId, false, noBetAmount, fee, networkID, chainID, height)
	if err != nil {
		t.Fatalf("Failed to buy NO shares: %v", err)
	}
	included, err = waitForTxInclusion(queryRPCURL, noBettorAddr, noTxHash, 30*time.Second)
	if err != nil || !included {
		t.Fatalf("Buy NO shares tx not included: %v", err)
	}
	failedCount, _ = checkTxNotFailed(queryRPCURL, noBettorAddr)
	if failedCount > baselineFailedNo {
		t.Fatalf("NO bettor has %d new failed transactions", failedCount-baselineFailedNo)
	}
	t.Logf("NO shares bought: %s", noTxHash)

	// Record balances before resolution
	yesBefore, _ := getAccountBalance(queryRPCURL, yesBettorAddr)
	noBefore, _ := getAccountBalance(queryRPCURL, noBettorAddr)
	t.Logf("Balances before resolve — YES bettor: %d, NO bettor: %d", yesBefore, noBefore)

	// Step 6: Creator resolves market with YES outcome
	t.Log("Step 6: Resolving market with YES outcome...")

	height, _ = getHeight(queryRPCURL)
	resolveTxHash, err := sendResolveMarketTx(queryRPCURL, creatorKey, creatorAddr, marketId, true, fee, networkID, chainID, height)
	if err != nil {
		t.Fatalf("Failed to resolve market: %v", err)
	}
	included, err = waitForTxInclusion(queryRPCURL, creatorAddr, resolveTxHash, 30*time.Second)
	if err != nil || !included {
		t.Fatalf("Resolve market tx not included: %v", err)
	}
	failedCount, _ = checkTxNotFailed(queryRPCURL, creatorAddr)
	if failedCount > baselineFailedCreator {
		t.Fatalf("Creator has %d new failed transactions after resolve", failedCount-baselineFailedCreator)
	}
	t.Logf("Market resolved: %s", resolveTxHash)

	// Step 7: Verify payouts
	t.Log("Step 7: Verifying payouts...")

	yesAfter, _ := getAccountBalance(queryRPCURL, yesBettorAddr)
	noAfter, _ := getAccountBalance(queryRPCURL, noBettorAddr)
	t.Logf("Balances after resolve — YES bettor: %d, NO bettor: %d", yesAfter, noAfter)

	// YES bettor should have gained: payout = (100M * 150M) / 100M = 150M
	// So their balance should increase by 150M
	totalPool := yesBetAmount + noBetAmount
	expectedPayout := (yesBetAmount * totalPool) / yesBetAmount
	t.Logf("Expected payout to YES bettor: %d (total pool: %d)", expectedPayout, totalPool)

	if yesAfter <= yesBefore {
		t.Errorf("YES bettor balance should have increased: before=%d after=%d", yesBefore, yesAfter)
	}
	if noAfter != noBefore {
		t.Errorf("NO bettor balance should be unchanged: before=%d after=%d", noBefore, noAfter)
	}

	// Step 8: Negative test — buy shares on resolved market should fail
	t.Log("Step 8: Negative test — buy shares on resolved market...")

	failedBeforeStep8, _ := checkTxNotFailed(queryRPCURL, yesBettorAddr)
	height, _ = getHeight(queryRPCURL)
	_, err = sendBuySharesTx(queryRPCURL, yesBettorKey, yesBettorAddr, marketId, true, yesBetAmount, fee, networkID, chainID, height)
	if err != nil {
		t.Logf("Buy on resolved market correctly rejected at submission: %v", err)
	} else {
		time.Sleep(5 * time.Second)
		failedCount, _ = checkTxNotFailed(queryRPCURL, yesBettorAddr)
		if failedCount > failedBeforeStep8 {
			t.Logf("Buy on resolved market correctly failed during delivery (new failures: %d)", failedCount-failedBeforeStep8)
		} else {
			t.Error("Buy on resolved market should have failed but didn't")
		}
	}

	// Step 9: Negative test — non-creator resolve should fail
	t.Log("Step 9: Negative test — non-creator resolve...")

	// Create a second market for this test
	market2Question := fmt.Sprintf("Test market 2 [%d]", time.Now().UnixMicro())
	height, _ = getHeight(queryRPCURL)
	create2TxHash, err := sendCreateMarketTx(queryRPCURL, creatorKey, creatorAddr, market2Question, fee, networkID, chainID, height)
	if err != nil {
		t.Fatalf("Failed to create market 2: %v", err)
	}
	included, err = waitForTxInclusion(queryRPCURL, creatorAddr, create2TxHash, 30*time.Second)
	if err != nil || !included {
		t.Fatalf("Create market 2 tx not included: %v", err)
	}

	// Find market 2's ID and try to resolve from non-creator — should fail
	market2Id, err := findMarketIdByQuestion(market2Question, creatorAddr)
	if err != nil {
		t.Fatalf("Failed to find market 2 ID: %v", err)
	}
	t.Logf("Discovered market 2 ID: %d", market2Id)
	height, _ = getHeight(queryRPCURL)
	failedBeforeStep9, _ := checkTxNotFailed(queryRPCURL, yesBettorAddr)
	_, err = sendResolveMarketTx(queryRPCURL, yesBettorKey, yesBettorAddr, market2Id, true, fee, networkID, chainID, height)
	if err != nil {
		t.Logf("Non-creator resolve correctly rejected at submission: %v", err)
	} else {
		time.Sleep(5 * time.Second)
		failedCount, _ = checkTxNotFailed(queryRPCURL, yesBettorAddr)
		if failedCount > failedBeforeStep9 {
			t.Logf("Non-creator resolve correctly failed during delivery (new failures: %d)", failedCount-failedBeforeStep9)
		} else {
			t.Error("Non-creator resolve should have failed but didn't")
		}
	}

	t.Log("All prediction market tests completed!")
}

// TestWebSocketEvents verifies that the WebSocket server broadcasts events
func TestWebSocketEvents(t *testing.T) {
	ws, err := websocket.Dial("ws://localhost:36660/ws", "", "http://localhost")
	if err != nil {
		t.Fatalf("Failed to connect to WebSocket: %v", err)
	}
	defer ws.Close()

	events := make(chan map[string]interface{}, 100)
	go func() {
		for {
			var msg string
			if err := websocket.Message.Receive(ws, &msg); err != nil {
				return
			}
			var event map[string]interface{}
			if err := json.Unmarshal([]byte(msg), &event); err == nil {
				events <- event
			}
		}
	}()

	timeout := time.After(30 * time.Second)
	var sawEndBlock bool
	for !sawEndBlock {
		select {
		case event := <-events:
			eventType, _ := event["type"].(string)
			t.Logf("Received WebSocket event: %s", eventType)
			if eventType == "end_block" {
				sawEndBlock = true
				if markets, ok := event["markets"]; ok {
					t.Logf("End block contains markets: %v", markets)
				}
			}
		case <-timeout:
			t.Fatal("Timed out waiting for end_block WebSocket event")
		}
	}

	t.Log("WebSocket events verified!")
}

// --- Helper functions ---

// findMarketIdByQuestion connects to the WebSocket, reads an end_block event,
// and finds the market with the given question created by the given address.
// Returns the market ID. This is needed because market IDs are auto-incremented
// and depend on blockchain state (not reset between test runs).
func findMarketIdByQuestion(question, creatorAddr string) (uint64, error) {
	ws, err := websocket.Dial("ws://localhost:36660/ws", "", "http://localhost")
	if err != nil {
		return 0, fmt.Errorf("websocket connect failed: %v", err)
	}
	defer ws.Close()
	creatorBytes, _ := hex.DecodeString(creatorAddr)
	creatorB64 := base64.StdEncoding.EncodeToString(creatorBytes)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		ws.SetDeadline(deadline)
		var raw []byte
		if err := websocket.Message.Receive(ws, &raw); err != nil {
			return 0, fmt.Errorf("websocket receive failed: %v", err)
		}
		var event map[string]interface{}
		if err := json.Unmarshal(raw, &event); err != nil {
			continue
		}
		if event["type"] != "end_block" {
			continue
		}
		markets, ok := event["markets"].([]interface{})
		if !ok {
			continue
		}
		for _, m := range markets {
			mMap, ok := m.(map[string]interface{})
			if !ok {
				continue
			}
			if mMap["question"] == question && mMap["creatorAddress"] == creatorB64 {
				// market ID can be float64 from JSON
				switch id := mMap["id"].(type) {
				case float64:
					return uint64(id), nil
				case nil:
					// id=0 is omitted in JSON (zero value), so nil means 0
					return 0, nil
				}
			}
		}
	}
	return 0, fmt.Errorf("market with question %q not found in end_block events", question)
}


type keyGroup struct {
	Address    string `json:"address"`
	PublicKey  string `json:"publicKey"`
	PrivateKey string `json:"privateKey"`
}

// findKeystoreAddress lists all keystore keys and finds the one starting with prefix
func findKeystoreAddress(adminRPCURL, prefix, password string) (string, error) {
	// GET /v1/admin/keystore returns the full keystore with addressMap
	resp, err := http.Get(adminRPCURL + "/v1/admin/keystore")
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	var keystore struct {
		AddressMap map[string]interface{} `json:"addressMap"`
	}
	if err := json.Unmarshal(respBody, &keystore); err != nil {
		return "", fmt.Errorf("failed to parse keystore: %v, body: %s", err, string(respBody))
	}
	for addr := range keystore.AddressMap {
		if len(addr) >= len(prefix) && addr[:len(prefix)] == prefix {
			return addr, nil
		}
	}
	return "", fmt.Errorf("no keystore address found starting with %s", prefix)
}

// getOrCreateKey tries to get an existing key by nickname, creating it if not found.
func getOrCreateKey(rpcURL, nickname, password string) (string, *keyGroup, error) {
	// Try to get by nickname first
	kg, err := keystoreGetKeyByNickname(rpcURL, nickname, password)
	if err == nil && kg.Address != "" {
		return kg.Address, kg, nil
	}
	// Create new key
	addr, err := keystoreNewKey(rpcURL, nickname, password)
	if err != nil {
		return "", nil, fmt.Errorf("failed to create key %s: %v", nickname, err)
	}
	kg, err = keystoreGetKey(rpcURL, addr, password)
	if err != nil {
		return "", nil, fmt.Errorf("failed to get key %s: %v", nickname, err)
	}
	return addr, kg, nil
}

func keystoreGetKeyByNickname(rpcURL, nickname, password string) (*keyGroup, error) {
	reqJSON := fmt.Sprintf(`{"nickname":"%s","password":"%s"}`, nickname, password)
	respBody, err := postRawJSON(rpcURL+"/v1/admin/keystore-get", reqJSON)
	if err != nil {
		return nil, err
	}
	var kg keyGroup
	if err := json.Unmarshal(respBody, &kg); err != nil {
		return nil, fmt.Errorf("failed to parse response: %v, body: %s", err, string(respBody))
	}
	return &kg, nil
}

func keystoreNewKey(rpcURL, nickname, password string) (string, error) {
	reqJSON := fmt.Sprintf(`{"nickname":"%s","password":"%s"}`, nickname, password)
	respBody, err := postRawJSON(rpcURL+"/v1/admin/keystore-new-key", reqJSON)
	if err != nil {
		return "", err
	}
	var address string
	if err := json.Unmarshal(respBody, &address); err != nil {
		return "", fmt.Errorf("failed to parse response: %v, body: %s", err, string(respBody))
	}
	return address, nil
}

func keystoreGetKey(rpcURL, address, password string) (*keyGroup, error) {
	reqJSON := fmt.Sprintf(`{"address":"%s","password":"%s"}`, address, password)
	respBody, err := postRawJSON(rpcURL+"/v1/admin/keystore-get", reqJSON)
	if err != nil {
		return nil, err
	}
	var kg keyGroup
	if err := json.Unmarshal(respBody, &kg); err != nil {
		return nil, fmt.Errorf("failed to parse response: %v, body: %s", err, string(respBody))
	}
	return &kg, nil
}

func getHeight(rpcURL string) (uint64, error) {
	respBody, err := postRawJSON(rpcURL+"/v1/query/height", "{}")
	if err != nil {
		return 0, err
	}
	var result struct {
		Height uint64 `json:"height"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return 0, fmt.Errorf("failed to parse response: %v", err)
	}
	return result.Height, nil
}

func getAccountBalance(rpcURL, address string) (uint64, error) {
	reqJSON := fmt.Sprintf(`{"address":"%s"}`, address)
	respBody, err := postRawJSON(rpcURL+"/v1/query/account", reqJSON)
	if err != nil {
		return 0, err
	}
	var result struct {
		Amount uint64 `json:"amount"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return 0, fmt.Errorf("failed to parse response: %v, body: %s", err, string(respBody))
	}
	return result.Amount, nil
}

func waitForTxInclusion(rpcURL, senderAddr, txHash string, timeout time.Duration) (bool, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		reqJSON := fmt.Sprintf(`{"address":"%s","perPage":20}`, senderAddr)
		respBody, err := postRawJSON(rpcURL+"/v1/query/txs-by-sender", reqJSON)
		if err != nil {
			time.Sleep(1 * time.Second)
			continue
		}
		var result struct {
			Results []struct {
				TxHash string `json:"txHash"`
			} `json:"results"`
		}
		if err := json.Unmarshal(respBody, &result); err != nil {
			time.Sleep(1 * time.Second)
			continue
		}
		for _, tx := range result.Results {
			if tx.TxHash == txHash {
				return true, nil
			}
		}
		time.Sleep(1 * time.Second)
	}
	return false, fmt.Errorf("transaction %s not included within timeout", txHash)
}

func checkTxNotFailed(rpcURL, senderAddr string) (int, error) {
	reqJSON := fmt.Sprintf(`{"address":"%s","perPage":20}`, senderAddr)
	respBody, err := postRawJSON(rpcURL+"/v1/query/failed-txs", reqJSON)
	if err != nil {
		return 0, err
	}
	var result struct {
		TotalCount int `json:"totalCount"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return 0, fmt.Errorf("failed to parse response: %v, body: %s", err, string(respBody))
	}
	return result.TotalCount, nil
}

func hexToBase64(hexStr string) string {
	b, _ := hex.DecodeString(hexStr)
	return base64.StdEncoding.EncodeToString(b)
}

func postRawJSON(url string, jsonBody string) ([]byte, error) {
	resp, err := http.Post(url, "application/json", bytes.NewBufferString(jsonBody))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(respBody))
	}
	return respBody, nil
}

// --- Transaction builders ---

func sendSendTx(rpcURL string, senderKey *keyGroup, fromAddr, toAddr string, amount, fee, networkID, chainID, height uint64) (string, error) {
	from, _ := hex.DecodeString(fromAddr)
	to, _ := hex.DecodeString(toAddr)
	msgProto := &contract.MessageSend{
		FromAddress: from,
		ToAddress:   to,
		Amount:      amount,
	}
	// "send" is a registered message type — use msg field format
	return buildSignAndSendRegisteredTx(rpcURL, senderKey, "send", "type.googleapis.com/types.MessageSend", msgProto, fee, networkID, chainID, height)
}

func sendCreateMarketTx(rpcURL string, creatorKey *keyGroup, creatorAddr, question string, fee, networkID, chainID, height uint64) (string, error) {
	creator, _ := hex.DecodeString(creatorAddr)
	msgProto := &contract.MessageCreateMarket{
		CreatorAddress: creator,
		Question:       question,
	}
	return buildSignAndSendPluginTx(rpcURL, creatorKey, "create_market", "type.googleapis.com/types.MessageCreateMarket", msgProto, fee, networkID, chainID, height)
}

func sendBuySharesTx(rpcURL string, buyerKey *keyGroup, buyerAddr string, marketId uint64, yes bool, amount, fee, networkID, chainID, height uint64) (string, error) {
	buyer, _ := hex.DecodeString(buyerAddr)
	msgProto := &contract.MessageBuyShares{
		BuyerAddress: buyer,
		MarketId:     marketId,
		Yes:          yes,
		Amount:       amount,
	}
	return buildSignAndSendPluginTx(rpcURL, buyerKey, "buy_shares", "type.googleapis.com/types.MessageBuyShares", msgProto, fee, networkID, chainID, height)
}

func sendResolveMarketTx(rpcURL string, creatorKey *keyGroup, creatorAddr string, marketId uint64, outcome bool, fee, networkID, chainID, height uint64) (string, error) {
	creator, _ := hex.DecodeString(creatorAddr)
	msgProto := &contract.MessageResolveMarket{
		CreatorAddress: creator,
		MarketId:       marketId,
		Outcome:        outcome,
	}
	return buildSignAndSendPluginTx(rpcURL, creatorKey, "resolve_market", "type.googleapis.com/types.MessageResolveMarket", msgProto, fee, networkID, chainID, height)
}

// buildSignAndSendRegisteredTx builds and sends a transaction for types registered in the main chain
// (like "send") which use the "msg" JSON field format.
func buildSignAndSendRegisteredTx(rpcURL string, signerKey *keyGroup, msgType, typeURL string, msgProto proto.Message, fee, networkID, chainID, height uint64) (string, error) {
	txTime := uint64(time.Now().UnixMicro())

	msgBytes, err := proto.Marshal(msgProto)
	if err != nil {
		return "", fmt.Errorf("failed to marshal message: %v", err)
	}
	msgAny := &anypb.Any{TypeUrl: typeURL, Value: msgBytes}

	signBytes, err := crypto.GetSignBytes(msgType, msgAny, txTime, height, fee, "", networkID, chainID)
	if err != nil {
		return "", fmt.Errorf("failed to get sign bytes: %v", err)
	}

	privKey, err := crypto.StringToBLS12381PrivateKey(signerKey.PrivateKey)
	if err != nil {
		return "", fmt.Errorf("failed to parse private key: %v", err)
	}
	signature := privKey.Sign(signBytes)
	pubKeyBytes, _ := hex.DecodeString(signerKey.PublicKey)

	// For registered types, use the "msg" field with JSON representation
	from, _ := hex.DecodeString(signerKey.Address)
	_ = from
	// Build JSON msg based on proto fields
	msgJSON := protoToJSONMap(msgProto)

	tx := map[string]interface{}{
		"type": msgType,
		"msg":  msgJSON,
		"signature": map[string]string{
			"publicKey": hex.EncodeToString(pubKeyBytes),
			"signature": hex.EncodeToString(signature),
		},
		"time":          txTime,
		"createdHeight": height,
		"fee":           fee,
		"memo":          "",
		"networkID":     networkID,
		"chainID":       chainID,
	}

	return submitTx(rpcURL, tx)
}

// buildSignAndSendPluginTx builds and sends a transaction for plugin-only types
// which use the "msgTypeUrl"/"msgBytes" format for exact byte control.
func buildSignAndSendPluginTx(rpcURL string, signerKey *keyGroup, msgType, typeURL string, msgProto proto.Message, fee, networkID, chainID, height uint64) (string, error) {
	txTime := uint64(time.Now().UnixMicro())

	msgBytes, err := proto.Marshal(msgProto)
	if err != nil {
		return "", fmt.Errorf("failed to marshal message: %v", err)
	}
	msgAny := &anypb.Any{TypeUrl: typeURL, Value: msgBytes}

	signBytes, err := crypto.GetSignBytes(msgType, msgAny, txTime, height, fee, "", networkID, chainID)
	if err != nil {
		return "", fmt.Errorf("failed to get sign bytes: %v", err)
	}

	privKey, err := crypto.StringToBLS12381PrivateKey(signerKey.PrivateKey)
	if err != nil {
		return "", fmt.Errorf("failed to parse private key: %v", err)
	}
	signature := privKey.Sign(signBytes)
	pubKeyBytes, _ := hex.DecodeString(signerKey.PublicKey)
	msgProtoBytes, _ := proto.Marshal(msgProto)

	tx := map[string]interface{}{
		"type":       msgType,
		"msgTypeUrl": typeURL,
		"msgBytes":   hex.EncodeToString(msgProtoBytes),
		"signature": map[string]string{
			"publicKey": hex.EncodeToString(pubKeyBytes),
			"signature": hex.EncodeToString(signature),
		},
		"time":          txTime,
		"createdHeight": height,
		"fee":           fee,
		"memo":          "",
		"networkID":     networkID,
		"chainID":       chainID,
	}

	return submitTx(rpcURL, tx)
}

func submitTx(rpcURL string, tx map[string]interface{}) (string, error) {
	txJSONBytes, err := json.MarshalIndent(tx, "", "  ")
	if err != nil {
		return "", fmt.Errorf("failed to marshal transaction: %v", err)
	}

	respBody, err := postRawJSON(rpcURL+"/v1/tx", string(txJSONBytes))
	if err != nil {
		return "", fmt.Errorf("failed to send transaction: %v", err)
	}

	var txHash string
	if err := json.Unmarshal(respBody, &txHash); err != nil {
		return "", fmt.Errorf("failed to parse response: %v, body: %s", err, string(respBody))
	}
	return txHash, nil
}

// protoToJSONMap converts a proto message's bytes fields to base64 for protojson compatibility
func protoToJSONMap(msg proto.Message) map[string]interface{} {
	switch m := msg.(type) {
	case *contract.MessageSend:
		return map[string]interface{}{
			"fromAddress": base64.StdEncoding.EncodeToString(m.FromAddress),
			"toAddress":   base64.StdEncoding.EncodeToString(m.ToAddress),
			"amount":      float64(m.Amount),
		}
	default:
		return nil
	}
}
