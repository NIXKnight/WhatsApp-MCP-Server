package api

import "net/http"

// ---- GET /api/identity --------------------------------------------------

// Identity returns the authenticated bridge account's verified non-AD phone
// and LID identities without exposing cryptographic keys or unrelated contacts.
func (h *Handler) Identity(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requireOperation(w, r, OpIdentityRead)
	if !ok {
		return
	}

	self := h.selfIdentity()
	if !requireAccountScope(w, p, self.AccountJID) {
		return
	}

	aliases := self.Aliases
	if aliases == nil {
		aliases = []string{}
	}

	writeJSON(w, http.StatusOK, IdentityResponse{
		AccountJID:  self.AccountJID,
		PhoneJID:    self.PhoneJID,
		LIDJID:      self.LIDJID,
		Aliases:     aliases,
		IsConnected: self.IsConnected,
		State:       self.State,
	})
}
