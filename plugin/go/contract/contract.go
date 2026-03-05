package contract

import (
	"bytes"
	"encoding/binary"
	"log"
	"math/rand"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
)

/* This file contains the base contract implementation that overrides the basic 'transfer' functionality */

// PluginConfig: the configuration of the contract
var ContractConfig = &PluginConfig{
	Name:    "go_plugin_contract",
	Id:      1,
	Version: 1,
	SupportedTransactions: []string{
		"send",
		"create_market",
		"buy_shares",
		"resolve_market",
	},
	TransactionTypeUrls: []string{
		"type.googleapis.com/types.MessageSend",
		"type.googleapis.com/types.MessageCreateMarket",
		"type.googleapis.com/types.MessageBuyShares",
		"type.googleapis.com/types.MessageResolveMarket",
	},
	EventTypeUrls: nil,
}

// init sets FileDescriptorProtos after ensuring .pb.go files are initialized
func init() {
	// Explicitly initialize the proto files first to ensure File_*_proto are set
	file_account_proto_init()
	file_event_proto_init()
	file_plugin_proto_init()
	file_tx_proto_init()

	var fds [][]byte
	// Include google/protobuf/any.proto first as it's a dependency of event.proto and tx.proto
	for _, file := range []protoreflect.FileDescriptor{
		anypb.File_google_protobuf_any_proto,
		File_account_proto, File_event_proto, File_plugin_proto, File_tx_proto,
	} {
		fd, _ := proto.Marshal(protodesc.ToFileDescriptorProto(file))
		fds = append(fds, fd)
	}
	ContractConfig.FileDescriptorProtos = fds
}

// Contract() defines the smart contract that implements the extended logic of the nested chain
type Contract struct {
	Config    Config
	FSMConfig *PluginFSMConfig // fsm configuration
	plugin    *Plugin          // plugin connection
	fsmId     uint64           // the id of the requesting fsm
}

// Genesis() implements logic to import a json file to create the state at height 0 and export the state at any height
func (c *Contract) Genesis(_ *PluginGenesisRequest) *PluginGenesisResponse {
	return &PluginGenesisResponse{} // TODO map out original token holders
}

// BeginBlock() is code that is executed at the start of `applying` the block
func (c *Contract) BeginBlock(_ *PluginBeginRequest) *PluginBeginResponse {
	return &PluginBeginResponse{}
}

// CheckTx() is code that is executed to statelessly validate a transaction
func (c *Contract) CheckTx(request *PluginCheckRequest) *PluginCheckResponse {
	// validate fee
	resp, err := c.plugin.StateRead(c, &PluginStateReadRequest{
		Keys: []*PluginKeyRead{
			{QueryId: rand.Uint64(), Key: KeyForFeeParams()},
		}})
	if err == nil {
		err = resp.Error
	}
	// handle error
	if err != nil {
		return &PluginCheckResponse{Error: err}
	}
	// convert bytes into fee parameters
	minFees := new(FeeParams)
	if err = Unmarshal(resp.Results[0].Entries[0].Value, minFees); err != nil {
		return &PluginCheckResponse{Error: err}
	}
	// check for the minimum fee
	if request.Tx.Fee < minFees.SendFee {
		return &PluginCheckResponse{Error: ErrTxFeeBelowStateLimit()}
	}
	// get the message
	msg, err := FromAny(request.Tx.Msg)
	if err != nil {
		return &PluginCheckResponse{Error: err}
	}
	// handle the message
	switch x := msg.(type) {
	case *MessageSend:
		return c.CheckMessageSend(x)
	case *MessageCreateMarket:
		return c.CheckMessageCreateMarket(x)
	case *MessageBuyShares:
		return c.CheckMessageBuyShares(x)
	case *MessageResolveMarket:
		return c.CheckMessageResolveMarket(x)
	default:
		return &PluginCheckResponse{Error: ErrInvalidMessageCast()}
	}
}

// DeliverTx() is code that is executed to apply a transaction
func (c *Contract) DeliverTx(request *PluginDeliverRequest) *PluginDeliverResponse {
	// get the message
	msg, err := FromAny(request.Tx.Msg)
	if err != nil {
		return &PluginDeliverResponse{Error: err}
	}
	// handle the message
	switch x := msg.(type) {
	case *MessageSend:
		return c.DeliverMessageSend(x, request.Tx.Fee)
	case *MessageCreateMarket:
		return c.DeliverMessageCreateMarket(x, request.Tx.Fee)
	case *MessageBuyShares:
		return c.DeliverMessageBuyShares(x, request.Tx.Fee)
	case *MessageResolveMarket:
		return c.DeliverMessageResolveMarket(x, request.Tx.Fee)
	default:
		return &PluginDeliverResponse{Error: ErrInvalidMessageCast()}
	}
}

// EndBlock() is code that is executed at the end of 'applying' a block
func (c *Contract) EndBlock(req *PluginEndRequest) *PluginEndResponse {
	if !c.plugin.ShouldBroadcastEndBlock(req.Height) {
		return &PluginEndResponse{}
	}
	// range scan all markets
	queryId := rand.Uint64()
	resp, err := c.plugin.StateRead(c, &PluginStateReadRequest{
		Ranges: []*PluginRangeRead{
			{QueryId: queryId, Prefix: JoinLenPrefix(marketPrefix)},
		},
	})
	if err != nil || resp.Error != nil {
		return &PluginEndResponse{}
	}
	var markets []*Market
	for _, result := range resp.Results {
		if result.QueryId != queryId {
			continue
		}
		for _, entry := range result.Entries {
			m := new(Market)
			if e := Unmarshal(entry.Value, m); e == nil {
				markets = append(markets, m)
			}
		}
	}
	BroadcastAll(map[string]interface{}{
		"type":    "end_block",
		"height":  req.Height,
		"markets": markets,
	})
	return &PluginEndResponse{}
}

// CheckMessageSend() statelessly validates a 'send' message
func (c *Contract) CheckMessageSend(msg *MessageSend) *PluginCheckResponse {
	// check sender address
	if len(msg.FromAddress) != 20 {
		return &PluginCheckResponse{Error: ErrInvalidAddress()}
	}
	// check recipient address
	if len(msg.ToAddress) != 20 {
		return &PluginCheckResponse{Error: ErrInvalidAddress()}
	}
	// check amount
	if msg.Amount == 0 {
		return &PluginCheckResponse{Error: ErrInvalidAmount()}
	}
	// return the authorized signers
	return &PluginCheckResponse{Recipient: msg.ToAddress, AuthorizedSigners: [][]byte{msg.FromAddress}}
}

// DeliverMessageSend() handles a 'send' message
func (c *Contract) DeliverMessageSend(msg *MessageSend, fee uint64) *PluginDeliverResponse {
	log.Printf("DeliverMessageSend called: from=%x to=%x amount=%d fee=%d", msg.FromAddress, msg.ToAddress, msg.Amount, fee)
	var (
		fromKey, toKey, feePoolKey         []byte
		fromBytes, toBytes, feePoolBytes   []byte
		fromQueryId, toQueryId, feeQueryId = rand.Uint64(), rand.Uint64(), rand.Uint64()
		from, to, feePool                  = new(Account), new(Account), new(Pool)
	)
	// calculate the from key and to key
	fromKey, toKey, feePoolKey = KeyForAccount(msg.FromAddress), KeyForAccount(msg.ToAddress), KeyForFeePool(c.Config.ChainId)
	log.Printf("Keys: fromKey=%x toKey=%x feePoolKey=%x", fromKey, toKey, feePoolKey)
	// get the from and to account
	response, err := c.plugin.StateRead(c, &PluginStateReadRequest{
		Keys: []*PluginKeyRead{
			{QueryId: feeQueryId, Key: feePoolKey},
			{QueryId: fromQueryId, Key: fromKey},
			{QueryId: toQueryId, Key: toKey},
		}})
	// check for internal error
	if err != nil {
		log.Printf("StateRead error: %v", err)
		return &PluginDeliverResponse{Error: err}
	}
	// ensure no error fsm error
	if response.Error != nil {
		log.Printf("StateRead FSM error: %v", response.Error)
		return &PluginDeliverResponse{Error: response.Error}
	}
	log.Printf("StateRead returned %d results", len(response.Results))
	// get the from bytes and to bytes
	for _, resp := range response.Results {
		log.Printf("Result QueryId=%d Entries=%d", resp.QueryId, len(resp.Entries))
		if len(resp.Entries) == 0 {
			log.Printf("WARNING: No entries for QueryId=%d", resp.QueryId)
			continue
		}
		switch resp.QueryId {
		case fromQueryId:
			fromBytes = resp.Entries[0].Value
			log.Printf("fromBytes len=%d", len(fromBytes))
		case toQueryId:
			toBytes = resp.Entries[0].Value
			log.Printf("toBytes len=%d", len(toBytes))
		case feeQueryId:
			feePoolBytes = resp.Entries[0].Value
			log.Printf("feePoolBytes len=%d", len(feePoolBytes))
		}
	}
	// add fee to 'amount to deduct'
	amountToDeduct := msg.Amount + fee
	// convert the bytes to account structures
	if err = Unmarshal(fromBytes, from); err != nil {
		return &PluginDeliverResponse{Error: err}
	}
	if err = Unmarshal(toBytes, to); err != nil {
		return &PluginDeliverResponse{Error: err}
	}
	if err = Unmarshal(feePoolBytes, feePool); err != nil {
		return &PluginDeliverResponse{Error: err}
	}
	log.Printf("from.Amount=%d to.Amount=%d feePool.Amount=%d", from.Amount, to.Amount, feePool.Amount)
	// if the account amount is less than the amount to subtract; return insufficient funds
	if from.Amount < amountToDeduct {
		log.Printf("ERROR: Insufficient funds: from.Amount=%d amountToDeduct=%d", from.Amount, amountToDeduct)
		return &PluginDeliverResponse{Error: ErrInsufficientFunds()}
	}
	// for self-transfer, use same account data
	if bytes.Equal(fromKey, toKey) {
		to = from
	}
	// subtract from sender
	from.Amount -= amountToDeduct
	// add the fee to the 'fee pool'
	feePool.Amount += fee
	// add to recipient
	to.Amount += msg.Amount
	log.Printf("AFTER: from.Amount=%d to.Amount=%d feePool.Amount=%d", from.Amount, to.Amount, feePool.Amount)
	// convert the accounts to bytes
	fromBytes, err = Marshal(from)
	if err != nil {
		return &PluginDeliverResponse{Error: err}
	}
	toBytes, err = Marshal(to)
	if err != nil {
		return &PluginDeliverResponse{Error: err}
	}
	feePoolBytes, err = Marshal(feePool)
	if err != nil {
		return &PluginDeliverResponse{Error: err}
	}
	// execute writes to the database
	var resp *PluginStateWriteResponse
	// if the from account is drained - delete the from account
	if from.Amount == 0 {
		resp, err = c.plugin.StateWrite(c, &PluginStateWriteRequest{
			Sets: []*PluginSetOp{
				{Key: feePoolKey, Value: feePoolBytes},
				{Key: toKey, Value: toBytes},
			},
			Deletes: []*PluginDeleteOp{{Key: fromKey}},
		})
	} else {
		resp, err = c.plugin.StateWrite(c, &PluginStateWriteRequest{
			Sets: []*PluginSetOp{
				{Key: feePoolKey, Value: feePoolBytes},
				{Key: toKey, Value: toBytes},
				{Key: fromKey, Value: fromBytes},
			},
		})
	}
	if err != nil {
		log.Printf("StateWrite internal error: %v", err)
		return &PluginDeliverResponse{Error: err}
	}
	if resp.Error != nil {
		log.Printf("StateWrite FSM error: %v", resp.Error)
		return &PluginDeliverResponse{Error: resp.Error}
	}
	log.Printf("StateWrite SUCCESS!")
	return &PluginDeliverResponse{}
}

var (
	accountPrefix = []byte{1}  // store key prefix for accounts
	poolPrefix    = []byte{2}  // store key prefix for pools
	paramsPrefix  = []byte{7}  // store key prefix for governance parameters
	marketPrefix  = []byte{24} // plugin-only: prediction markets
	sharesPrefix  = []byte{25} // plugin-only: bettor shares per market
	counterPrefix = []byte{26} // plugin-only: market ID counter
)

// KeyForAccount() returns the state database key for an account
func KeyForAccount(addr []byte) []byte {
	return JoinLenPrefix(accountPrefix, addr)
}

// KeyForFeeParams() returns the state database key for governance controlled 'fee parameters'
func KeyForFeeParams() []byte {
	return JoinLenPrefix(paramsPrefix, []byte("/f/"))
}

// KeyForFeeParams() returns the state database key for governance controlled 'fee parameters'
func KeyForFeePool(chainId uint64) []byte {
	return JoinLenPrefix(poolPrefix, formatUint64(chainId))
}

func formatUint64(u uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, u)
	return b
}

// KeyForMarket returns the state key for a market by ID
func KeyForMarket(id uint64) []byte {
	return JoinLenPrefix(marketPrefix, formatUint64(id))
}

// KeyForShares returns the state key for a bettor's shares in a market
func KeyForShares(marketId uint64, addr []byte) []byte {
	return JoinLenPrefix(sharesPrefix, formatUint64(marketId), addr)
}

// KeyForCounter returns the state key for the market ID counter
func KeyForCounter() []byte {
	return JoinLenPrefix(counterPrefix)
}

// addrFromSharesKey extracts the 20-byte bettor address from a shares key
func addrFromSharesKey(key []byte) []byte {
	// key layout: [1][25][8][marketId 8 bytes][20][addr 20 bytes]
	// skip: 1+1 + 1+8 + 1 = 12 bytes
	if len(key) < 32 {
		return nil
	}
	return key[12:32]
}

// CheckMessageCreateMarket statelessly validates a create_market message
func (c *Contract) CheckMessageCreateMarket(msg *MessageCreateMarket) *PluginCheckResponse {
	if len(msg.CreatorAddress) != 20 {
		return &PluginCheckResponse{Error: ErrInvalidAddress()}
	}
	if msg.Question == "" {
		return &PluginCheckResponse{Error: ErrInvalidAmount()}
	}
	return &PluginCheckResponse{AuthorizedSigners: [][]byte{msg.CreatorAddress}}
}

// CheckMessageBuyShares statelessly validates a buy_shares message
func (c *Contract) CheckMessageBuyShares(msg *MessageBuyShares) *PluginCheckResponse {
	if len(msg.BuyerAddress) != 20 {
		return &PluginCheckResponse{Error: ErrInvalidAddress()}
	}
	if msg.Amount == 0 {
		return &PluginCheckResponse{Error: ErrInvalidAmount()}
	}
	return &PluginCheckResponse{AuthorizedSigners: [][]byte{msg.BuyerAddress}}
}

// CheckMessageResolveMarket statelessly validates a resolve_market message
func (c *Contract) CheckMessageResolveMarket(msg *MessageResolveMarket) *PluginCheckResponse {
	if len(msg.CreatorAddress) != 20 {
		return &PluginCheckResponse{Error: ErrInvalidAddress()}
	}
	return &PluginCheckResponse{AuthorizedSigners: [][]byte{msg.CreatorAddress}}
}

// DeliverMessageCreateMarket handles a create_market message
func (c *Contract) DeliverMessageCreateMarket(msg *MessageCreateMarket, fee uint64) *PluginDeliverResponse {
	log.Printf("DeliverMessageCreateMarket: creator=%x question=%q fee=%d", msg.CreatorAddress, msg.Question, fee)
	var (
		creatorQueryId = rand.Uint64()
		counterQueryId = rand.Uint64()
		feeQueryId     = rand.Uint64()
		creatorKey     = KeyForAccount(msg.CreatorAddress)
		counterKey     = KeyForCounter()
		feePoolKey     = KeyForFeePool(c.Config.ChainId)
	)
	resp, err := c.plugin.StateRead(c, &PluginStateReadRequest{
		Keys: []*PluginKeyRead{
			{QueryId: creatorQueryId, Key: creatorKey},
			{QueryId: counterQueryId, Key: counterKey},
			{QueryId: feeQueryId, Key: feePoolKey},
		},
	})
	if err != nil {
		return &PluginDeliverResponse{Error: err}
	}
	if resp.Error != nil {
		return &PluginDeliverResponse{Error: resp.Error}
	}
	creator, counter, feePool := new(Account), new(MarketCounter), new(Pool)
	var creatorBytes, counterBytes, feePoolBytes []byte
	for _, r := range resp.Results {
		if len(r.Entries) == 0 {
			continue
		}
		switch r.QueryId {
		case creatorQueryId:
			creatorBytes = r.Entries[0].Value
		case counterQueryId:
			counterBytes = r.Entries[0].Value
		case feeQueryId:
			feePoolBytes = r.Entries[0].Value
		}
	}
	if e := Unmarshal(creatorBytes, creator); e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	if e := Unmarshal(counterBytes, counter); e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	if e := Unmarshal(feePoolBytes, feePool); e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	if creator.Amount < fee {
		return &PluginDeliverResponse{Error: ErrInsufficientFunds()}
	}
	// assign auto-incremented ID (start at 1)
	counter.NextId++
	marketId := counter.NextId
	creator.Amount -= fee
	feePool.Amount += fee
	market := &Market{
		Id:             marketId,
		CreatorAddress: msg.CreatorAddress,
		Question:       msg.Question,
	}
	marketBytes, e := Marshal(market)
	if e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	counterBytes, e = Marshal(counter)
	if e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	creatorBytes, e = Marshal(creator)
	if e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	feePoolBytes, e = Marshal(feePool)
	if e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	sets := []*PluginSetOp{
		{Key: KeyForMarket(marketId), Value: marketBytes},
		{Key: counterKey, Value: counterBytes},
		{Key: feePoolKey, Value: feePoolBytes},
	}
	if creator.Amount == 0 {
		wResp, e2 := c.plugin.StateWrite(c, &PluginStateWriteRequest{
			Sets:    sets,
			Deletes: []*PluginDeleteOp{{Key: creatorKey}},
		})
		if e2 != nil {
			return &PluginDeliverResponse{Error: e2}
		}
		if wResp.Error != nil {
			return &PluginDeliverResponse{Error: wResp.Error}
		}
	} else {
		sets = append(sets, &PluginSetOp{Key: creatorKey, Value: creatorBytes})
		wResp, e2 := c.plugin.StateWrite(c, &PluginStateWriteRequest{Sets: sets})
		if e2 != nil {
			return &PluginDeliverResponse{Error: e2}
		}
		if wResp.Error != nil {
			return &PluginDeliverResponse{Error: wResp.Error}
		}
	}
	log.Printf("DeliverMessageCreateMarket: created market id=%d", marketId)
	return &PluginDeliverResponse{}
}

// DeliverMessageBuyShares handles a buy_shares message
func (c *Contract) DeliverMessageBuyShares(msg *MessageBuyShares, fee uint64) *PluginDeliverResponse {
	log.Printf("DeliverMessageBuyShares: buyer=%x market=%d yes=%v amount=%d fee=%d", msg.BuyerAddress, msg.MarketId, msg.Yes, msg.Amount, fee)
	var (
		buyerQueryId  = rand.Uint64()
		marketQueryId = rand.Uint64()
		sharesQueryId = rand.Uint64()
		feeQueryId    = rand.Uint64()
		buyerKey      = KeyForAccount(msg.BuyerAddress)
		marketKey     = KeyForMarket(msg.MarketId)
		sharesKey     = KeyForShares(msg.MarketId, msg.BuyerAddress)
		feePoolKey    = KeyForFeePool(c.Config.ChainId)
	)
	resp, err := c.plugin.StateRead(c, &PluginStateReadRequest{
		Keys: []*PluginKeyRead{
			{QueryId: buyerQueryId, Key: buyerKey},
			{QueryId: marketQueryId, Key: marketKey},
			{QueryId: sharesQueryId, Key: sharesKey},
			{QueryId: feeQueryId, Key: feePoolKey},
		},
	})
	if err != nil {
		return &PluginDeliverResponse{Error: err}
	}
	if resp.Error != nil {
		return &PluginDeliverResponse{Error: resp.Error}
	}
	buyer, market, shares, feePool := new(Account), new(Market), new(MarketShares), new(Pool)
	var buyerBytes, marketBytes, sharesBytes, feePoolBytes []byte
	for _, r := range resp.Results {
		if len(r.Entries) == 0 {
			continue
		}
		switch r.QueryId {
		case buyerQueryId:
			buyerBytes = r.Entries[0].Value
		case marketQueryId:
			marketBytes = r.Entries[0].Value
		case sharesQueryId:
			sharesBytes = r.Entries[0].Value
		case feeQueryId:
			feePoolBytes = r.Entries[0].Value
		}
	}
	if e := Unmarshal(buyerBytes, buyer); e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	if e := Unmarshal(marketBytes, market); e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	if e := Unmarshal(sharesBytes, shares); e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	if e := Unmarshal(feePoolBytes, feePool); e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	// market must exist and be open
	if market.Id == 0 {
		return &PluginDeliverResponse{Error: ErrMarketNotFound()}
	}
	if market.Resolved {
		return &PluginDeliverResponse{Error: ErrMarketResolved()}
	}
	total := msg.Amount + fee
	if buyer.Amount < total {
		return &PluginDeliverResponse{Error: ErrInsufficientFunds()}
	}
	buyer.Amount -= total
	feePool.Amount += fee
	if msg.Yes {
		market.YesPool += msg.Amount
		shares.YesAmount += msg.Amount
	} else {
		market.NoPool += msg.Amount
		shares.NoAmount += msg.Amount
	}
	marketBytes, e := Marshal(market)
	if e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	sharesBytes, e = Marshal(shares)
	if e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	feePoolBytes, e = Marshal(feePool)
	if e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	sets := []*PluginSetOp{
		{Key: marketKey, Value: marketBytes},
		{Key: sharesKey, Value: sharesBytes},
		{Key: feePoolKey, Value: feePoolBytes},
	}
	if buyer.Amount == 0 {
		wResp, e2 := c.plugin.StateWrite(c, &PluginStateWriteRequest{
			Sets:    sets,
			Deletes: []*PluginDeleteOp{{Key: buyerKey}},
		})
		if e2 != nil {
			return &PluginDeliverResponse{Error: e2}
		}
		if wResp.Error != nil {
			return &PluginDeliverResponse{Error: wResp.Error}
		}
	} else {
		buyerBytes, e = Marshal(buyer)
		if e != nil {
			return &PluginDeliverResponse{Error: e}
		}
		sets = append(sets, &PluginSetOp{Key: buyerKey, Value: buyerBytes})
		wResp, e2 := c.plugin.StateWrite(c, &PluginStateWriteRequest{Sets: sets})
		if e2 != nil {
			return &PluginDeliverResponse{Error: e2}
		}
		if wResp.Error != nil {
			return &PluginDeliverResponse{Error: wResp.Error}
		}
	}
	log.Printf("DeliverMessageBuyShares: success market=%d yes=%v amount=%d", msg.MarketId, msg.Yes, msg.Amount)
	return &PluginDeliverResponse{}
}

// DeliverMessageResolveMarket handles a resolve_market message
func (c *Contract) DeliverMessageResolveMarket(msg *MessageResolveMarket, fee uint64) *PluginDeliverResponse {
	log.Printf("DeliverMessageResolveMarket: creator=%x market=%d outcome=%v fee=%d", msg.CreatorAddress, msg.MarketId, msg.Outcome, fee)
	var (
		creatorQueryId = rand.Uint64()
		marketQueryId  = rand.Uint64()
		sharesQueryId  = rand.Uint64()
		feeQueryId     = rand.Uint64()
		creatorKey     = KeyForAccount(msg.CreatorAddress)
		marketKey      = KeyForMarket(msg.MarketId)
		feePoolKey     = KeyForFeePool(c.Config.ChainId)
		sharesRangeKey = JoinLenPrefix(sharesPrefix, formatUint64(msg.MarketId))
	)
	resp, err := c.plugin.StateRead(c, &PluginStateReadRequest{
		Keys: []*PluginKeyRead{
			{QueryId: creatorQueryId, Key: creatorKey},
			{QueryId: marketQueryId, Key: marketKey},
			{QueryId: feeQueryId, Key: feePoolKey},
		},
		Ranges: []*PluginRangeRead{
			{QueryId: sharesQueryId, Prefix: sharesRangeKey},
		},
	})
	if err != nil {
		return &PluginDeliverResponse{Error: err}
	}
	if resp.Error != nil {
		return &PluginDeliverResponse{Error: resp.Error}
	}
	creator, market, feePool := new(Account), new(Market), new(Pool)
	var creatorBytes, marketBytes, feePoolBytes []byte
	type sharesEntry struct {
		addr   []byte
		shares *MarketShares
	}
	var allShares []sharesEntry
	for _, r := range resp.Results {
		switch r.QueryId {
		case creatorQueryId:
			if len(r.Entries) > 0 {
				creatorBytes = r.Entries[0].Value
			}
		case marketQueryId:
			if len(r.Entries) > 0 {
				marketBytes = r.Entries[0].Value
			}
		case feeQueryId:
			if len(r.Entries) > 0 {
				feePoolBytes = r.Entries[0].Value
			}
		case sharesQueryId:
			for _, entry := range r.Entries {
				addr := addrFromSharesKey(entry.Key)
				if addr == nil {
					continue
				}
				s := new(MarketShares)
				if e := Unmarshal(entry.Value, s); e == nil {
					allShares = append(allShares, sharesEntry{addr: addr, shares: s})
				}
			}
		}
	}
	if e := Unmarshal(creatorBytes, creator); e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	if e := Unmarshal(marketBytes, market); e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	if e := Unmarshal(feePoolBytes, feePool); e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	// market must exist, be open, and caller must be creator
	if market.Id == 0 {
		return &PluginDeliverResponse{Error: ErrMarketNotFound()}
	}
	if market.Resolved {
		return &PluginDeliverResponse{Error: ErrMarketResolved()}
	}
	if !bytes.Equal(market.CreatorAddress, msg.CreatorAddress) {
		return &PluginDeliverResponse{Error: ErrNotMarketCreator()}
	}
	if creator.Amount < fee {
		return &PluginDeliverResponse{Error: ErrInsufficientFunds()}
	}
	creator.Amount -= fee
	feePool.Amount += fee
	// mark market resolved
	market.Resolved = true
	market.Outcome = msg.Outcome
	totalPool := market.YesPool + market.NoPool
	var winningPool uint64
	if msg.Outcome {
		winningPool = market.YesPool
	} else {
		winningPool = market.NoPool
	}
	// collect all state writes
	sets := []*PluginSetOp{{Key: feePoolKey, Value: nil}}
	var creatorDeletes []*PluginDeleteOp
	// update winner accounts
	// We need to batch-read all winner accounts then write them
	// Build keys for winners
	type winnerInfo struct {
		addr   []byte
		bet    uint64
		payout uint64
	}
	var winners []winnerInfo
	if winningPool > 0 {
		for _, se := range allShares {
			var bet uint64
			if msg.Outcome {
				bet = se.shares.YesAmount
			} else {
				bet = se.shares.NoAmount
			}
			if bet == 0 {
				continue
			}
			payout := bet * totalPool / winningPool
			winners = append(winners, winnerInfo{addr: se.addr, bet: bet, payout: payout})
		}
	}
	// read winner accounts in a batch
	var winnerQueryIds []uint64
	var winnerKeys [][]byte
	winnerReadKeys := make([]*PluginKeyRead, len(winners))
	for i, w := range winners {
		qid := rand.Uint64()
		winnerQueryIds = append(winnerQueryIds, qid)
		wKey := KeyForAccount(w.addr)
		winnerKeys = append(winnerKeys, wKey)
		winnerReadKeys[i] = &PluginKeyRead{QueryId: qid, Key: wKey}
	}
	winnerAccounts := make([]*Account, len(winners))
	winnerAccountBytes := make([][]byte, len(winners))
	if len(winnerReadKeys) > 0 {
		wResp, werr := c.plugin.StateRead(c, &PluginStateReadRequest{Keys: winnerReadKeys})
		if werr != nil {
			return &PluginDeliverResponse{Error: werr}
		}
		if wResp.Error != nil {
			return &PluginDeliverResponse{Error: wResp.Error}
		}
		for _, r := range wResp.Results {
			for i, qid := range winnerQueryIds {
				if r.QueryId == qid {
					acc := new(Account)
					if len(r.Entries) > 0 {
						if e := Unmarshal(r.Entries[0].Value, acc); e != nil {
							return &PluginDeliverResponse{Error: e}
						}
					}
					winnerAccounts[i] = acc
				}
			}
		}
	}
	// apply payouts
	for i, w := range winners {
		if winnerAccounts[i] == nil {
			winnerAccounts[i] = new(Account)
		}
		winnerAccounts[i].Amount += w.payout
		b, e := Marshal(winnerAccounts[i])
		if e != nil {
			return &PluginDeliverResponse{Error: e}
		}
		winnerAccountBytes[i] = b
	}
	// marshal updated market, creator, fee pool
	marketBytes, e := Marshal(market)
	if e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	feePoolBytes, e = Marshal(feePool)
	if e != nil {
		return &PluginDeliverResponse{Error: e}
	}
	sets = []*PluginSetOp{
		{Key: marketKey, Value: marketBytes},
		{Key: feePoolKey, Value: feePoolBytes},
	}
	for i, w := range winners {
		sets = append(sets, &PluginSetOp{Key: winnerKeys[i], Value: winnerAccountBytes[i]})
		_ = w
	}
	if creator.Amount == 0 {
		creatorDeletes = append(creatorDeletes, &PluginDeleteOp{Key: creatorKey})
	} else {
		creatorBytes, e = Marshal(creator)
		if e != nil {
			return &PluginDeliverResponse{Error: e}
		}
		sets = append(sets, &PluginSetOp{Key: creatorKey, Value: creatorBytes})
	}
	wResp, e2 := c.plugin.StateWrite(c, &PluginStateWriteRequest{Sets: sets, Deletes: creatorDeletes})
	if e2 != nil {
		return &PluginDeliverResponse{Error: e2}
	}
	if wResp.Error != nil {
		return &PluginDeliverResponse{Error: wResp.Error}
	}
	log.Printf("DeliverMessageResolveMarket: resolved market=%d outcome=%v winners=%d", msg.MarketId, msg.Outcome, len(winners))
	return &PluginDeliverResponse{}
}
