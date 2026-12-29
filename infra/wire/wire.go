// Package wire is the protocol between the services' process and the
// simulator. Services never use it: they use the clients in infra/.
package wire

// Kind is the type of a Value.
type Kind uint8

// The value kinds a document field can hold.
const (
	KNull Kind = iota
	KString
	KInt
	KBool
	KTime // unix nanoseconds in I
)

// Value is one document field.
type Value struct {
	K Kind
	S string
	I int64
	B bool
}

// Doc is a stored document: field name to value.
type Doc map[string]Value

// CondOp is a comparison in a condition.
type CondOp string

// The comparisons a condition can make.
const (
	OpEq        CondOp = "eq"
	OpNe        CondOp = "ne"
	OpIn        CondOp = "in"
	OpNin       CondOp = "nin"
	OpLt        CondOp = "lt"
	OpLte       CondOp = "lte"
	OpGt        CondOp = "gt"
	OpGte       CondOp = "gte"
	OpExists    CondOp = "exists"
	OpNotExists CondOp = "notexists"
	// OpOlderThan: the time field is before the store's clock minus V.I nanoseconds.
	OpOlderThan CondOp = "olderthan"
	// OpNewerThan: the time field is at or after the store's clock minus V.I nanoseconds.
	OpNewerThan CondOp = "newerthan"
)

// Cond is one condition on a field. Conditions in a list are ANDed.
type Cond struct {
	Field string
	Op    CondOp
	V     Value
	Vs    []Value
}

// Request is one call from a service goroutine.
type Request struct {
	Seq   uint64
	GID   int64
	Op    string
	RT    *RTArgs
	Store *StoreArgs
	Queue *QueueArgs
	Cloud *CloudArgs
	Agent *AgentArgs
}

// Error is a failed call.
type Error struct {
	Code string
	Msg  string
}

// Error codes.
const (
	ErrCodeTimeout      = "timeout"
	ErrCodeUnavailable  = "unavailable"
	ErrCodeThrottled    = "throttled"
	ErrCodeUnauthorized = "unauthorized"
	ErrCodeGone         = "gone"
	ErrCodeInvalid      = "invalid"
	ErrCodeJobTimeout   = "job_timeout"
	ErrCodeShutdown     = "shutdown"
	ErrCodeMisuse       = "misuse"
)

// Reply answers a Request.
type Reply struct {
	Seq   uint64
	Now   int64 // the caller's clock, unix nanoseconds
	Err   *Error
	RT    *RTReply
	Store *StoreReply
	Queue *QueueReply
	Cloud *CloudReply
}

// ServiceSpec names a service and how many replicas it runs.
type ServiceSpec struct {
	Name     string
	Replicas int
}

// RTArgs are the runtime's arguments.
type RTArgs struct {
	Name     string
	D        int64
	MID      int64
	Group    int64
	Limit    int
	ErrMsg   string
	Panic    string
	Services []ServiceSpec
	Prefix   string
}

// RTReply is the runtime's answer.
type RTReply struct {
	GID     int64
	Roots   []int64
	MID     int64
	Group   int64
	ID      string
	ErrMsg  string
	Service string
	Replica int
	LogPath string
}

// BulkOp is one item of a bulk write.
type BulkOp struct {
	Kind        string // "put", "update" or "delete"
	Account     string
	ID          string
	Doc         Doc
	Set         Doc
	SetOnInsert Doc
	Unset       []string
	If          []Cond
	Upsert      bool
}

// StoreArgs are a store call's arguments.
type StoreArgs struct {
	Coll        string
	Account     string
	ID          string
	Fields      []string
	Where       []Cond
	Limit       int
	Skip        int
	After       string
	Doc         Doc
	Set         Doc
	SetOnInsert Doc
	Unset       []string
	If          []Cond
	Upsert      bool
	Ops         []BulkOp
}

// ItemResult is the result of one write.
type ItemResult struct {
	Matched  bool
	Modified bool
	Inserted bool
	Doc      Doc
	Err      *Error
}

// StoreReply is a store call's answer.
type StoreReply struct {
	Found   bool
	Doc     Doc
	Docs    Docs
	Next    string
	N       int
	Result  ItemResult
	Results []ItemResult
}

// QEntry is one message of a batch send.
type QEntry struct {
	Body  []byte
	Delay int64
	Group string
}

// QueueArgs are a queue call's arguments.
type QueueArgs struct {
	Queue    string
	Entries  []QEntry
	Max      int
	Wait     int64
	Receipts []string
}

// QMsg is a received message.
type QMsg struct {
	ID           string
	Body         []byte
	Receipt      string
	ReceiveCount int
	Group        string
	SentAt       int64
}

// QueueReply is a queue call's answer.
type QueueReply struct {
	Msgs []QMsg
	Errs []Error // one per entry; an empty Code means it was sent
}

// CloudArgs are a cloud call's arguments.
type CloudArgs struct {
	Account    string
	Region     string
	IDs        []string
	Tags       map[string]string // volumes: only those with all of these tags
	Types      []string
	MaxResults int
	NextToken  string
}

// CloudVolume is a volume as the cloud describes it.
type CloudVolume struct {
	ID         string
	Region     string
	SizeGiB    int
	Type       string
	IOPS       int
	Throughput int
	State      string
	AttachedTo string
	Tags       map[string]string
	CreateTime int64
}

// CloudInstance is an instance as the cloud describes it.
type CloudInstance struct {
	ID         string
	Region     string
	Type       string
	State      string
	LaunchTime int64
}

// InstanceType describes an instance type.
type InstanceType struct {
	Name       string
	VCPUs      int
	MemoryMiB  int
	MaxVolumes int
}

// CloudReply is a cloud call's answer.
type CloudReply struct {
	Regions   []string
	Volumes   []CloudVolume
	Instances []CloudInstance
	Types     []InstanceType
	NextToken string
}

// AgentArgs are an agent post's arguments.
type AgentArgs struct {
	Account  string
	Instance string
	Body     []byte
}
