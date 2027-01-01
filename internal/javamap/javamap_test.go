package javamap

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

func first(keys string, order []string) string {
	in := strings.Split(keys, ",")
	for _, k := range order {
		if slices.Contains(in, k) {
			return k
		}
	}
	return ""
}

// The orders the service was measured to use (ExtendDB suite, see the
// package comment).
func TestOrder(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"a", "a"},
		{":c,:b", ":b,:c"},
		{":a,:e", ":a,:e"},
		{":e,:a", ":e,:a"},
		{":e,:a,:p", ":p,:e,:a"},
		{"mid,zeta,alpha", "zeta,mid,alpha"},
		{"delta,echo,alpha,zeta,mid", "delta,zeta,mid,echo,alpha"},
		{"b,z,y,a,x,c,i", "a,b,c,x,y,i,z"},
		{"kk,eu,pp,xx,br,cc,ue,dd,nn", "kk,pp,xx,cc,dd,nn,eu,br,ue"},
	} {
		if got := strings.Join(Order(strings.Split(c.in, ",")), ","); got != c.want {
			t.Errorf("%s: got %s, want %s", c.in, got, c.want)
		}
	}
}

// A bucket of nine keys in 64 buckets is a tree, whose root comes first.
func TestOrderTree(t *testing.T) {
	for _, c := range []struct{ all, faulty, want string }{
		{":bi,:acw,:bj,:azn,:anb,:bk,:axl,:bl,:aey,:apd,:bm,:aau,:avj,:bn,:arf,:bo,:ath,:bp,:bat,:bq,:bcv,:br,:bs,:bt,:bu,:bv,:bw,:bx,:by,:bz",
			":acw,:azn,:anb,:axl,:aey,:apd,:aau,:avj,:arf,:ath,:bat,:bcv", ":arf"},
		{":nvc,:elg,:ctq,:gzs,:blk,:vaf,:wko,:avu,:anm,:xgl,:xil,:cro,:ilc,:krg,:khe,:kyu,:wiv,:qzp,:ooj,:ppp",
			":nvc,:elg,:ctq,:gzs,:vaf,:wko,:avu,:anm,:xil,:cro,:ilc,:krg", ":elg"},
		{"yll,yzb,eqm,jhx,yfn,aqx,ooa,cec,vzc,eim,wsm,mym,fxe,yya,qip,twe,ora,xku,rsb,mef,lsi,fid,aoo,hrk,xgi",
			"yll,yzb,eqm,jhx,yfn,aqx,ooa,cec,vzc,eim,wsm,mym,fxe,yya,qip,twe,ora,xku,rsb,mef,lsi,fid,aoo,hrk,xgi", "ooa"},
	} {
		if got := first(c.faulty, Order(strings.Split(c.all, ","))); got != c.want {
			t.Errorf("got %s, want %s", got, c.want)
		}
	}
}

// Keys with one hash code ("Aa" and "BB") fill one bucket: the order stays a
// permutation, and the tree balanced.
func TestOrderCollisions(t *testing.T) {
	var keys []string
	for i := range 1 << 16 {
		k := ""
		for b := range 16 {
			k += [2]string{"Aa", "BB"}[i>>b&1]
		}
		keys = append(keys, k)
	}
	keys = append(keys, "\U0001f600", "")
	got := slices.Clone(Order(keys))
	slices.Sort(got)
	slices.Sort(keys)
	if !slices.Equal(got, keys) {
		t.Error(fmt.Sprintf("%d keys out of %d", len(got), len(keys)))
	}
}
