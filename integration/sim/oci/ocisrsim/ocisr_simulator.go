// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocisrsim

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/oci-go-sdk/v65/cims"

	ocisim "github.com/dsx-ai-factory/remediation-orchestrator/integration/sim/oci"
)

type OCIServiceRequestSimulator struct {
	mux *http.ServeMux

	privateKeyPath string

	mu        sync.RWMutex
	incidents map[string]cims.Incident
}

func NewOCIServiceRequestSimulator(t *testing.T) (*OCIServiceRequestSimulator, error) {
	s := &OCIServiceRequestSimulator{
		mux:       http.NewServeMux(),
		incidents: make(map[string]cims.Incident),
	}
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		slog.Info("health check called")
		w.WriteHeader(http.StatusOK)
	})
	s.mux.HandleFunc("POST /20181231/v2/incidents", s.createIncident)
	s.mux.HandleFunc("GET /20181231/v2/incidents", s.listIncidents)
	s.mux.HandleFunc("PUT /20181231/v2/incidents/{incidentKey}", s.updateIncident)

	privateKeyPath, err := ocisim.WriteFakePrivateKey(t)
	if err != nil {
		return nil, fmt.Errorf("failed to write fake private key: %v", err)
	}
	s.privateKeyPath = privateKeyPath

	return s, nil
}

func (s *OCIServiceRequestSimulator) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *OCIServiceRequestSimulator) AdditionalModuleConfig(handlerAddress string) (string, string) {
	return "ocisr", fmt.Sprintf(`
tenancy_ocid = "tenancy_ocid"
region = "ap-sydney-1"
user_ocid = "user_ocid"
fingerprint = "fingerprint"
private_key_file_path = "%s"
cims_api_endpoint_override = "http://%s"
customer_support_id = "1234567890"
`, s.privateKeyPath, handlerAddress)
}

func (s *OCIServiceRequestSimulator) createIncident(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	slog.Info("create incident request received")
	payload, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Failed to read request body", http.StatusBadRequest)
		return
	}

	slog.Info("request body", "payload", string(payload))

	var incidentDetails cims.CreateIncident
	if err = json.Unmarshal(payload, &incidentDetails); err != nil {
		http.Error(w, "Failed to unmarshal request body", http.StatusBadRequest)
		return
	}

	slog.Info("unmarshalled request", "incidentDetails", incidentDetails)

	// validate some of the required fields
	if incidentDetails.Ticket == nil {
		http.Error(w, "Ticket is required", http.StatusBadRequest)
		return
	}

	if incidentDetails.Ticket.Title == nil {
		http.Error(w, "Ticket title is required", http.StatusBadRequest)
		return
	}

	if incidentDetails.Ticket.Description == nil {
		http.Error(w, "Ticket description is required", http.StatusBadRequest)
		return
	}

	if incidentDetails.Ticket.Severity == "" {
		http.Error(w, "Ticket severity is required", http.StatusBadRequest)
		return
	}

	if incidentDetails.CompartmentId == nil {
		http.Error(w, "Compartment ID is required", http.StatusBadRequest)
		return
	}

	if incidentDetails.ProblemType == "" {
		http.Error(w, "Problem type is required", http.StatusBadRequest)
		return
	}

	now := time.Now()
	incident := cims.Incident{
		CompartmentId: incidentDetails.CompartmentId,
		Key:           stringPtr(uuid.New().String()),
		ProblemType:   incidentDetails.ProblemType,
		Ticket: &cims.Ticket{
			Title:            incidentDetails.Ticket.Title,
			Description:      incidentDetails.Ticket.Description,
			Severity:         cims.TicketSeverityEnum(incidentDetails.Ticket.Severity),
			TimeCreated:      intPtr(int(now.Unix())),
			TimeUpdated:      intPtr(int(now.Unix())),
			LifecycleDetails: cims.LifecycleDetailsEnum(cims.LifecycleDetailsPendingWithOracle),
			LifecycleState:   cims.LifecycleStateEnum(cims.LifecycleStateActive),
		},
	}

	// store the incident in the in-memory cache
	s.mu.Lock()
	s.incidents[*incident.Key] = incident
	s.mu.Unlock()

	slog.Info("incident created", "incident", incident)

	responseBytes, err := json.Marshal(incident)
	if err != nil {
		http.Error(w, "Failed to marshal response", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusCreated)
	w.Header().Set("Content-Type", "application/json")
	w.Write(responseBytes)
}

func (s *OCIServiceRequestSimulator) listIncidents(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	slog.Info("list incidents request received")

	var sortBy cims.ListIncidentsSortByEnum
	sortByParam := r.URL.Query().Get("sortBy")
	if sortByParam == "" {
		sortBy = cims.ListIncidentsSortByDateupdated
	}

	var sortOrder cims.ListIncidentsSortOrderEnum
	sortOrderParam := r.URL.Query().Get("sortOrder")
	if sortOrderParam == "" {
		sortOrder = cims.ListIncidentsSortOrderAsc
	}

	slog.Info("listing incidents", "sortBy", sortBy, "sortOrder", sortOrder)

	incidents := make([]cims.IncidentSummary, 0, len(s.incidents))
	for _, incident := range s.incidents {
		incidents = append(incidents, cims.IncidentSummary{
			Key:           incident.Key,
			CompartmentId: incident.CompartmentId,
			ProblemType:   incident.ProblemType,
			Ticket: &cims.Ticket{
				Title:            incident.Ticket.Title,
				Description:      incident.Ticket.Description,
				Severity:         incident.Ticket.Severity,
				ResourceList:     incident.Ticket.ResourceList,
				TimeCreated:      incident.Ticket.TimeCreated,
				TimeUpdated:      incident.Ticket.TimeUpdated,
				LifecycleState:   incident.Ticket.LifecycleState,
				LifecycleDetails: incident.Ticket.LifecycleDetails,
			},
		})
	}

	// applying the sortOrder and sortBy to the results
	sort.Slice(incidents, func(i, j int) bool {
		switch sortBy {
		case cims.ListIncidentsSortByDateupdated:
			if sortOrder == cims.ListIncidentsSortOrderAsc {
				return *incidents[i].Ticket.TimeUpdated < *incidents[j].Ticket.TimeUpdated
			} else {
				return *incidents[i].Ticket.TimeUpdated > *incidents[j].Ticket.TimeUpdated
			}
		case cims.ListIncidentsSortBySeverity:
			if sortOrder == cims.ListIncidentsSortOrderAsc {
				return getSeverityInt(incidents[i].Ticket.Severity) < getSeverityInt(incidents[j].Ticket.Severity)
			} else {
				return getSeverityInt(incidents[i].Ticket.Severity) > getSeverityInt(incidents[j].Ticket.Severity)
			}
		}
		return false
	})

	responseBytes, err := json.Marshal(incidents)
	if err != nil {
		http.Error(w, "Failed to marshal response", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	w.Header().Set("Content-Type", "application/json")
	w.Write(responseBytes)
}

func (s *OCIServiceRequestSimulator) updateIncident(w http.ResponseWriter, r *http.Request) {
	incidentKey := r.PathValue("incidentKey")
	if incidentKey == "" {
		http.Error(w, "Incident key is required", http.StatusBadRequest)
		return
	}

	slog.Info("update incident request received", "incidentKey", incidentKey)

	s.mu.Lock()
	incident, ok := s.incidents[incidentKey]
	s.mu.Unlock()

	if !ok {
		slog.Error("incident not found", "incidentKey", incidentKey)
		http.Error(w, "Incident not found", http.StatusNotFound)
		return
	}

	defer r.Body.Close()

	payload, err := io.ReadAll(r.Body)
	if err != nil {
		slog.Error("failed to read request body", "error", err)
		http.Error(w, "Failed to read request body", http.StatusBadRequest)
		return
	}

	var ui cims.UpdateIncident
	if err = json.Unmarshal(payload, &ui); err != nil {
		slog.Error("failed to unmarshal request body", "error", err)
		http.Error(w, "Failed to unmarshal request body", http.StatusBadRequest)
		return
	}

	slog.Info("unmarshalled request", "updateDetails", ui)

	tkt := ui.Ticket
	if tkt == nil {
		slog.Info("ticket is nil, so no update is needed")
		w.WriteHeader(http.StatusOK)
		return
	}

	res := tkt.Resource
	if res == nil {
		slog.Info("resource is nil, so no update is needed")
		w.WriteHeader(http.StatusOK)
		return
	}

	// ticket.Resource is of type *interface{} and it's meant to support both
	// a single item (UpdateResourceDetails) and list of items ([]UpdateActivityItemDetails).
	// Unfortunately, json.Unmarshal doesn't know how to unmarshal *interface{}
	// to a golang struct. So, we need to additional work to process this properly.
	var rdList []cims.UpdateResourceDetails

	// first we marshal resource back to json.
	resourceBytes, err := json.Marshal(res)
	if err != nil {
		slog.Error("failed to marshal resource", "resource", res, "error", err)
		http.Error(w, "Unable to marshal resource", http.StatusInternalServerError)
		return
	}

	// next we unmarshal the json back. we will attempt to unmarshal to a single item first.
	var rd cims.UpdateResourceDetails
	if err = json.Unmarshal(resourceBytes, &rd); err != nil {
		// if that fails, we will attempt to unmarshal it as a list of items.
		var idList []cims.UpdateActivityItemDetails
		if err = json.Unmarshal(resourceBytes, &idList); err != nil {
			// reaching here means that the resource is neither a single item nor a list of items.
			slog.Error("failed to unmarshal to UpdateActivityItemDetails", "error", err)
			http.Error(w, "Unable to parse UpdateResourceDetails", http.StatusBadRequest)
			return
		}

		// reaching here means that the resource is a list of items.
		rdList = make([]cims.UpdateResourceDetails, len(idList))
		for i, id := range idList {
			rdList[i] = cims.UpdateResourceDetails{Item: id}
		}
	} else {
		// reaching here means that the resource is a single item,
		// so we need to add it to rdList.
		rdList = append(rdList, rd)
	}

	slog.Info("parsed resource details list", "resourceDetailsList", rdList)

	// we allow only 1 close activity item in this simulator. i am not sure if
	// the real OCI API allows multiple close activity items.
	seenCloseActivity := false

	for _, rd := range rdList {
		itemDetails, ok := rd.Item.(cims.UpdateActivityItemDetails)
		if !ok {
			slog.Error("unable to parse resource details", "resourceDetails", rd)
			http.Error(w, "Unable to parse UpdateActivityItemDetails", http.StatusBadRequest)
			return
		}

		switch itemDetails.ActivityType {
		case cims.UpdateActivityItemDetailsActivityTypeClose:
			if seenCloseActivity {
				slog.Error("received multiple items with activity type UpdateActivityItemDetailsActivityTypeClose")
				http.Error(w, "Only one close activity is allowed", http.StatusBadRequest)
				return
			}
			seenCloseActivity = true

			// only modify lifecycle details. don't touch lifecycle state.
			incident.Ticket.LifecycleDetails = cims.LifecycleDetailsCloseRequested
			addActivityItem(&itemDetails, &incident)

			// simulate the closing of the incident after 30 seconds
			go func(key string) {
				time.Sleep(30 * time.Second)
				s.mu.Lock()
				defer s.mu.Unlock()

				i, ok := s.incidents[key]
				if !ok {
					// do nothing if the incident is not found
					return
				}
				closeIncident(&i)
				s.incidents[incidentKey] = i
			}(*incident.Key)

		case cims.UpdateActivityItemDetailsActivityTypeUpdate:
			addActivityItem(&itemDetails, &incident)
		default:
			http.Error(w, fmt.Sprintf("Activity type %s is not supported in the simulator", itemDetails.ActivityType), http.StatusBadRequest)
			return
		}
	}
	incident.Ticket.TimeUpdated = intPtr(int(time.Now().Unix()))

	// updating incident in the in-memory cache
	s.mu.Lock()
	s.incidents[incidentKey] = incident
	s.mu.Unlock()
	slog.Info("incident updated", "incident", incident)

	// writing the response
	slog.Info("marshalling incident", "incident", incident)
	responseBytes, err := json.Marshal(incident)
	if err != nil {
		http.Error(w, "Failed to marshal response", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Header().Set("Content-Type", "application/json")
	w.Write(responseBytes)
}

func (s *OCIServiceRequestSimulator) GetIncident(incidentKey string) (*cims.Incident, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	incident, ok := s.incidents[incidentKey]
	if !ok {
		return nil, fmt.Errorf("incident not found")
	}

	return &incident, nil
}

func (s *OCIServiceRequestSimulator) UpdateIncident(incidentKey string, state cims.LifecycleStateEnum, details cims.LifecycleDetailsEnum) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	incident, ok := s.incidents[incidentKey]
	if !ok {
		return fmt.Errorf("incident not found")
	}

	incident.Ticket.LifecycleState = state
	incident.Ticket.LifecycleDetails = details
	incident.Ticket.TimeUpdated = intPtr(int(time.Now().Add(time.Minute).Unix()))
	return nil
}

func stringPtr(s string) *string {
	return &s
}

func intPtr(i int) *int {
	return &i
}

func getSeverityInt(severity cims.TicketSeverityEnum) int {
	switch severity {
	case cims.TicketSeverityHighest:
		return 0
	case cims.TicketSeverityHigh:
		return 1
	case cims.TicketSeverityMedium:
		return 2
	case cims.TicketSeverityLow:
		return 3
	}

	return 4
}

func addActivityItem(itemDetails *cims.UpdateActivityItemDetails, incident *cims.Incident) {
	if itemDetails.Comments == nil {
		return
	}

	now := time.Now()
	incident.Ticket.ResourceList = append(incident.Ticket.ResourceList, cims.Resource{
		Item: cims.ActivityItem{
			Comments:       itemDetails.Comments,
			TimeCreated:    intPtr(int(now.Unix())),
			TimeUpdated:    intPtr(int(now.Unix())),
			ItemKey:        stringPtr(uuid.New().String()),
			ActivityAuthor: cims.ActivityItemActivityAuthorCustomer,
			ActivityType:   cims.ActivityItemActivityTypeNotes,
			ItemType:       cims.ActivityItemItemTypeComments,
		},
	})
}

func closeIncident(incident *cims.Incident) {
	incident.Ticket.LifecycleState = cims.LifecycleStateClosed
	incident.Ticket.LifecycleDetails = cims.LifecycleDetailsClosed
	incident.Ticket.TimeUpdated = intPtr(int(time.Now().Unix()))
	incident.Ticket.ResourceList = append(incident.Ticket.ResourceList, cims.Resource{
		Item: cims.ActivityItem{
			Comments:       stringPtr("Incident closed"),
			TimeCreated:    intPtr(int(time.Now().Unix())),
			TimeUpdated:    intPtr(int(time.Now().Unix())),
			ItemKey:        stringPtr(uuid.New().String()),
			ActivityAuthor: cims.ActivityItemActivityAuthorOracle,
			ActivityType:   cims.ActivityItemActivityTypeClose,
		},
	})
}
