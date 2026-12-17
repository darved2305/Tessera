package batch

import "sync"

type sendOrder struct {
	mu      sync.Mutex
	waiting [][]Item
	family  map[string]int
	fresh   int
	warm    []int
}

func newSendOrder(items []Item, minShared int) *sendOrder {
	o := &sendOrder{family: make(map[string]int, len(items))}
	byFamily := make(map[int]int)
	for i, family := range Families(items, minShared) {
		queue, known := byFamily[family]
		if !known {
			queue = len(o.waiting)
			o.waiting = append(o.waiting, nil)
			if family >= 0 {
				byFamily[family] = queue
			}
		}
		o.waiting[queue] = append(o.waiting[queue], items[i])
		o.family[items[i].CustomID] = queue
	}
	return o
}

func (o *sendOrder) next() (Item, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for len(o.warm) > 0 {
		queue := o.warm[len(o.warm)-1]
		o.warm = o.warm[:len(o.warm)-1]
		if len(o.waiting[queue]) > 0 {
			return o.take(queue), true
		}
	}
	for o.fresh < len(o.waiting) {
		queue := o.fresh
		o.fresh++
		if len(o.waiting[queue]) > 0 {
			return o.take(queue), true
		}
	}
	longest := -1
	for queue := range o.waiting {
		if len(o.waiting[queue]) > 0 && (longest < 0 || len(o.waiting[queue]) > len(o.waiting[longest])) {
			longest = queue
		}
	}
	if longest < 0 {
		return Item{}, false
	}
	return o.take(longest), true
}

func (o *sendOrder) take(queue int) Item {
	item := o.waiting[queue][0]
	o.waiting[queue] = o.waiting[queue][1:]
	return item
}

func (o *sendOrder) done(item Item) {
	o.mu.Lock()
	defer o.mu.Unlock()
	queue, known := o.family[item.CustomID]
	if !known || len(o.waiting[queue]) == 0 {
		return
	}
	for i, warm := range o.warm {
		if warm == queue {
			o.warm = append(o.warm[:i], o.warm[i+1:]...)
			break
		}
	}
	o.warm = append(o.warm, queue)
}

func (o *sendOrder) rest() []Item {
	o.mu.Lock()
	defer o.mu.Unlock()
	var left []Item
	for queue := range o.waiting {
		left = append(left, o.waiting[queue]...)
		o.waiting[queue] = nil
	}
	return left
}
