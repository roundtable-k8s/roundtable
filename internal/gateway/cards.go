package gateway

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/go-logr/logr"
	"github.com/nats-io/nats.go"

	natspkg "github.com/roundtable-k8s/roundtable/pkg/nats"
)

// CardSource reads knight agent cards (a *natspkg.CardStore satisfies it).
type CardSource interface {
	Get(key string) (*natspkg.AgentCard, error)
	TableKeys(table string) ([]string, error)
}

// LazyCards is a read-only CardSource on the cards KV bucket that binds to the
// bucket on first use, so a missing bucket or an unreachable NATS only fails
// the calls that need cards (and is retried on the next one).
type LazyCards struct {
	NC     *nats.Conn
	Bucket string

	mu    sync.Mutex
	store *natspkg.CardStore
}

func (l *LazyCards) open() (*natspkg.CardStore, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.store != nil {
		return l.store, nil
	}
	st, err := natspkg.OpenCardStore(l.NC, l.Bucket)
	if err != nil {
		return nil, err
	}
	l.store = st
	return st, nil
}

// Get implements CardSource.
func (l *LazyCards) Get(key string) (*natspkg.AgentCard, error) {
	st, err := l.open()
	if err != nil {
		return nil, err
	}
	return st.Get(key)
}

// TableKeys implements CardSource.
func (l *LazyCards) TableKeys(table string) ([]string, error) {
	st, err := l.open()
	if err != nil {
		return nil, err
	}
	return st.TableKeys(table)
}

// tableName is the RoundTable a knight's card is keyed under.
func tableName(table string) string {
	if table == "" {
		return defaultTableName
	}
	return table
}

// tableCards reads each table's cards once per listing.
type tableCards struct {
	src    CardSource
	log    logr.Logger
	tables map[string]map[string]*natspkg.AgentCard
}

func newTableCards(src CardSource, log logr.Logger) *tableCards {
	return &tableCards{src: src, log: log, tables: map[string]map[string]*natspkg.AgentCard{}}
}

func (t *tableCards) get(table, knight string) *natspkg.AgentCard {
	if t.src == nil {
		return nil
	}
	table = tableName(table)
	cards, ok := t.tables[table]
	if !ok {
		cards = map[string]*natspkg.AgentCard{}
		t.tables[table] = cards
		keys, err := t.src.TableKeys(table)
		if err != nil {
			t.log.Error(err, "Could not list agent cards; serving knights without them", "table", table)
			return nil
		}
		for _, key := range keys {
			card, err := t.src.Get(key)
			if err != nil {
				t.log.Error(err, "Could not read agent card", "key", key)
				continue
			}
			if card != nil {
				cards[key] = card
			}
		}
	}
	return cards[natspkg.CardKey(table, knight)]
}

func (i *KnightInfo) addCard(c *natspkg.AgentCard) {
	i.Description = c.Description
	for _, s := range c.Skills {
		i.Skills = append(i.Skills, s.ID)
	}
}

// GetKnight returns a knight's list fields and its agent card (nil when it has
// none or cards are unavailable). It only reads: no task is published, so a
// suspended knight stays suspended.
func (s *Service) GetKnight(ctx context.Context, namespace, name string) (*KnightDetail, error) {
	ns, err := s.namespace(namespace)
	if err != nil {
		return nil, err
	}
	if name == "" {
		return nil, fmt.Errorf("%w: knight is required", ErrInvalid)
	}
	if err := s.checkKnight(ctx, ns, name); err != nil {
		return nil, err
	}
	k, err := s.Resolver.Knight(ctx, ns, name)
	if err != nil {
		return nil, err
	}
	d := &KnightDetail{KnightInfo: knightInfo(k, s.Opts.DefaultKnightImage)}
	if s.Cards == nil {
		return d, nil
	}
	card, err := s.Cards.Get(natspkg.CardKey(tableName(d.RoundTable), d.Name))
	if err != nil {
		if !errors.Is(err, nats.ErrBucketNotFound) {
			s.Log.Error(err, "Could not read agent card", "knight", name)
		}
		return d, nil
	}
	if card != nil {
		d.Card = card
		d.addCard(card)
	}
	return d, nil
}
