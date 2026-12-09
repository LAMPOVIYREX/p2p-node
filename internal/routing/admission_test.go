package routing

import (
	"testing"
	"time"
)

func TestBucketAdmissionWithManyIdentities(t *testing.T) {
	const attempts = 64
	var self NodeID
	checks := make(chan NodeID, attempts)
	table := New(self, 4, func(c *Contact) bool {
		checks <- c.NodeID
		return true
	}, nil)

	originals := make(map[NodeID]bool)
	for range 4 {
		contact := mkContactInBucket(t, self, 255)
		originals[contact.NodeID] = true
		table.AddOrUpdate(contact)
	}
	for range attempts {
		table.AddOrUpdate(mkContactInBucket(t, self, 255))
	}
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for range attempts {
		select {
		case checked := <-checks:
			if !originals[checked] {
				t.Fatal("new identity entered the full bucket")
			}
		case <-timer.C:
			t.Fatal("not all admission attempts were checked")
		}
	}
	contacts := table.AllContacts()
	if len(contacts) != len(originals) {
		t.Fatalf("bucket size changed: %d", len(contacts))
	}
	for _, contact := range contacts {
		if !originals[contact.NodeID] {
			t.Fatal("new identity replaced a responsive incumbent")
		}
	}
	t.Logf("responsive incumbents retained: %d/%d; admission attempts checked: %d", len(contacts), len(originals), attempts)
}
