// Package expr parses, validates and evaluates DynamoDB expressions:
// ConditionExpression, FilterExpression, KeyConditionExpression, UpdateExpression and
// ProjectionExpression.
//
// Parsing does what DynamoDB does before reading the item: lexing, parsing, placeholder
// resolution and the static checks. Evaluation (eval.go, update.go, project.go,
// keymatch.go) then runs the trees against an item. Every error is an *Error whose
// Message is DynamoDB's exact text (checked against DynamoDB Local, see
// testdata/oracle.json and testdata/eval.json), to be returned as a ValidationException.
//
// # API
//
//	env := &expr.Env{Names: names, Values: values}          // one per request
//	if err := env.Validate(); err != nil { ... }            // placeholder maps
//	cond, err := expr.ParseCondition(src, env)              // Condition
//	filt, err := expr.ParseFilter(src, env)                 // Condition
//	upd, err := expr.ParseUpdate(src, env)                  // *Update
//	proj, err := expr.ParseProjection(src, env)             // *Projection
//	kc, err := expr.ParseKeyCondition(src, env)             // Condition
//	if err := env.CheckUnused(); err != nil { ... }         // unused #names / :values
//	err = expr.CheckKeyPaths(cond, schema)                  // pk.x, sk[0], ... (also filters,
//	                                                        // projections, update values)
//	err = expr.CheckUpdateKeys(upd, schema)                 // SET/REMOVE/ADD/DELETE on a key
//	key, err := expr.CheckKeyCondition(kc, schema)          // *KeyCondition
//	mk, err := expr.CheckMultiKeyCondition(kc, hash, rng)   // multi-attribute GSI key
//	leaves, err := expr.KeyLeaves(kc)                       // conditions in textual order
//
//	ok := expr.Eval(cond, item)                             // condition or filter; nil item = absent
//	newItem, err := upd.ApplyUpdate(oldOrKey, schema)       // run-time errors, see below
//	attrs := upd.ReturnedAttributes(item)                   // UPDATED_OLD / UPDATED_NEW
//	out := proj.Apply(item)                                 // or expr.Project(item, paths)
//	v, v2 := key.Sort.Bounds(); key.Match(item)             // key range and key test
//
// The trees are described in ast.go: Condition nodes (*AndCondition, *OrCondition,
// *NotCondition, *CompareCondition, *BetweenCondition, *InCondition, *FuncCondition),
// Operand nodes (*PathOperand, *ValueOperand, *FuncOperand, *ArithOperand), Path,
// *Update (actions in textual order), *Projection and *KeyCondition (sort key
// condition normalized with the key on the left). Format prints any of them.
//
// Env.Used (a Usage) accumulates the placeholders referenced by every expression
// parsed with that Env; Env.CheckUnused, Env.UnusedNames and Env.UnusedValues report
// the others in DynamoDB's order. Set Env.NameKeys / Env.ValueKeys to the keys in
// request order to reproduce DynamoDB's ordering exactly (it lists keys in Java
// HashMap order, which depends on insertion order on hash collisions).
//
// # Order of checks within a request (observed on DynamoDB Local)
//
// Callers must run the steps in this order so that a request with several errors
// reports the same one as DynamoDB:
//
//   - every operation: Env.Validate (names map before values map);
//   - PutItem, DeleteItem: ConditionExpression, CheckUnused, CheckKeyPaths(condition);
//   - UpdateItem: UpdateExpression, ConditionExpression, CheckUnused,
//     CheckKeyPaths(condition), CheckUpdateKeys(update), CheckKeyPaths(update);
//   - GetItem: ProjectionExpression, CheckUnused, CheckKeyPaths(projection);
//   - Scan: FilterExpression, ProjectionExpression, CheckUnused, CheckKeyPaths(filter)
//     (DynamoDB Local does not check the projection of a Scan);
//   - Query: FilterExpression, ProjectionExpression, KeyConditionExpression
//     (ParseKeyCondition), CheckUnused, CheckKeyPaths(filter),
//     CheckKeyPaths(projection), CheckKeyCondition.
//
// Each Parse* function fully validates its expression (syntax and semantics) before
// the next one is looked at. Within one expression the passes run in the order listed
// in check.go. Errors that depend on the item (an attribute of the wrong type at run
// time, a list index past the end, ...) are not raised here.
//
// # Limits
//
// Expressions are limited to 4096 UTF-16 code units, document paths to 32 elements,
// IN lists to 100 operands and expressions to 300 operators (logical operators,
// comparisons, BETWEEN, IN and functions; + and - and functions in updates). List
// indexes must fit in a signed 32-bit integer.
//
// # Reserved words
//
// reserved.go holds the official list (573 words) minus CONVERT and SIZE, which
// DynamoDB Local accepts as bare names; keywords of the grammar (ADD, AND, BETWEEN,
// DELETE, IN, NOT, OR, REMOVE, SET) are syntax errors instead. The check is
// case-insensitive and applies only to bare names, not to #name placeholders.
//
// # Evaluation (observed on DynamoDB Local, testdata/eval.json)
//
// Eval never fails: DynamoDB has no run-time error in conditions. An operand without a
// value (absent path, path through a value of the wrong type, list index past the end,
// size of a N, BOOL or NULL) makes every comparison and function that uses it false, so
// "<>" and NOT of it are true. "=" and "<>" compare any types (sets without regard to
// order, numbers numerically, L and M deeply); <, <=, >, >= and BETWEEN only compare two
// S (UTF-8 byte order, that is code point order), two N or two B (unsigned bytes), and
// are false otherwise, including for a BETWEEN whose bounds are inverted at run time.
// IN is "=" against each operand. begins_with works on S/S and B/B; contains is a
// substring test for S/S and B/B, membership for a set and an element of its type, and
// "any element equal" for a list. size counts UTF-16 code units for an S ("😀" is 2,
// "é" is 1), bytes for a B, elements for sets, L and M. attribute_type compares the type
// descriptor (bad type names are rejected statically).
//
// Callers evaluate the ConditionExpression of a write before applying its update: a
// false condition is reported (ConditionalCheckFailedException) even when the update
// would fail at run time.
//
// ApplyUpdate takes the stored item, or the request Key when the item does not exist
// (operands then read the key attributes: "SET a = pk" works on a new item). Its
// run-time messages (MsgUpdateInvalidPath, MsgUpdateBadType, MsgUpdateMissing, the
// number package's precision and range messages, types.MsgNestingShort and
// types.MsgUpdateItemTooLarge) and the order in which they win over each other are
// documented on ApplyUpdate. ReturnedAttributes gives what DynamoDB Local returns for
// UPDATED_OLD and UPDATED_NEW: whole top-level attributes whose action path exists.
//
// Project packs list elements in index order and merges paths into the same element;
// what selects nothing is left out, and containers left empty are dropped.
//
// A GSI key may have up to 4 HASH and 4 RANGE attributes
// (CheckMultiKeyCondition, CheckMultiKeyLeaves for legacy KeyConditions):
// equality on every HASH attribute, conditions on a leading run of RANGE
// attributes, an operator other than = only on the last one used. The
// order of the checks and the messages ("HASH key attributes h1, h2 must
// have equality conditions specified in the query", "RANGE key attributes
// a must have equality conditions specified in the query because a
// condition is present on key attribute b") follow DynamoDB Local, see
// CheckMultiKeyLeaves. MultiKeyCondition gives the HASH values, the leading
// RANGE equalities (RangeEq), the last condition (Last) and Match.
//
// KeyOp and keys.SortOp share their values, so an engine builds a Query range with
// keys.SortKeyRange(prefix, keys.SortOp(k.Sort.Op), v, v2) where v, v2 come from
// SortKeyCondition.Bounds; KeyCondition.Match tests one item with the same order.
//
// # PartiQL (partiql.go)
//
// Package partiql builds its trees directly: CheckPathOverlap runs the
// overlap tree on a list of paths, and CondOperand is a condition used as an
// operand (PartiQL's "b = attribute_exists(a)"), a BOOL telling whether the
// condition holds; the expression parsers never produce it.
//
// # Tests
//
// testdata/corpus.py sends about a thousand expressions to DynamoDB Local and stores the
// answers in testdata/oracle.json; testdata/fuzz.py does the same for 6000 random
// mutations of the valid ones (testdata/fuzz.json; its first run found mismatches that
// were then fixed, so a fresh seed is the honest measure). The Go tests replay both files
// without the oracle, and print the trees of the valid expressions to
// testdata/valid.golden (go test -update rewrites it). testdata/eval_corpus.py runs
// about 590 evaluation cases (conditions through PutItem and Scan, updates with
// UPDATED_OLD and UPDATED_NEW, projections through GetItem, key conditions through
// Query) and stores them in testdata/eval.json, which eval_test.go replays through the
// whole pipeline. testdata/adv/probe.py adds an adversarial corpus of cases absent from
// those two, in the same formats: testdata/adv_oracle.json (TestAdvOracle: syntax
// errors, placeholders, static type checks, two-error precedence in every expression
// type, and about 3500 overlapping path lists that pin down the "path two" of overlap
// messages) and testdata/adv_eval.json (TestAdvEvalCorpus: comparisons across types
// and number forms, contains/begins_with/size, SET past the end of lists, REMOVE of
// several indexes, ADD/DELETE on sets, list_append, if_not_exists, nested projections,
// random conditions, and the order of run-time update errors between two actions).
// eval_property_test.go runs every expression of the corpora against random items to
// check that evaluation never panics, modifies or aliases its inputs.
//
// # Known differences with DynamoDB Local
//
//   - In "Two document paths overlap/conflict" messages, the second path DynamoDB
//     names, and the order in which ApplyUpdate runs the actions (which decides the
//     run-time error reported), follow a java.util.HashMap whose hash for a path
//     element was fitted on DynamoDB Local (paths.go): it reproduces about 3400
//     answers, 534 of them held out, but it is a fit, unverified on the real service
//     and across DynamoDB Local versions.
//   - A :value written as a path element after '.' ("a.:v") is looked up as a name and
//     reported undefined; DynamoDB Local fails with "Internal server error" when that
//     :value exists in ExpressionAttributeValues.
//   - When an expression has both redundant parentheses and a syntax error, the one
//     reported depends on ANTLR's prediction; parser.go replays it approximately.
//     The replay shares one lookahead parser across its decisions, so a 4096-unit
//     expression of nested '(' costs milliseconds (TestDeepParensLinear).
//   - BETWEEN bound messages print numbers as stored in types.AV (canonical form),
//     where DynamoDB Local echoes the client's text ("1.50"); binary bounds print as
//     DynamoDB Local's Java buffer description, whose length is that of the bytes.
//   - A character outside the Basic Multilingual Plane in a syntax error is reported
//     as U+FFFD where DynamoDB sends a lone UTF-16 surrogate.
//   - size of an S follows DynamoDB Local (UTF-16 code units); the real service is
//     documented as counting characters, unverified for characters outside the BMP.
//   - ReturnedAttributes follows DynamoDB Local (whole top-level attributes); the real
//     service may return only the updated nested paths, unverified.
package expr
