package sim

import "inventory/infra/wire"

// ruleSet is called on each write, delete, resize, listing and refresh
// acknowledgment, and once at the end. The default checks nothing.
type ruleSet interface {
	volumeRules(c *Checker, w string, k key, before *sdoc, bd, ad wire.Doc, bs, as, kind string, baseRev int64)
	connectionRules(c *Checker, w string, k key, ad wire.Doc)
	deleteRules(c *Checker, writer, coll string, k key, before *sdoc)
	resizeAsked(c *Checker, acct, id string, want, ask perf)
	listedRegion(c *Checker, si *svcInst, account, region string, start int64)
	refreshAcked(c *Checker, svc string, body []byte, receivedAt int64)
	feedRules(c *Checker)
}

var rules ruleSet = noRules{}

type noRules struct{}

func (noRules) volumeRules(*Checker, string, key, *sdoc, wire.Doc, wire.Doc, string, string, string, int64) {
}
func (noRules) connectionRules(*Checker, string, key, wire.Doc)        {}
func (noRules) deleteRules(*Checker, string, string, key, *sdoc)       {}
func (noRules) resizeAsked(*Checker, string, string, perf, perf)       {}
func (noRules) listedRegion(*Checker, *svcInst, string, string, int64) {}
func (noRules) refreshAcked(*Checker, string, []byte, int64)           {}
func (noRules) feedRules(*Checker)                                     {}
