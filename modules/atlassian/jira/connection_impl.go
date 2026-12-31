// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	v2 "github.com/ctreminiom/go-atlassian/v2/jira/v2"
	v3 "github.com/ctreminiom/go-atlassian/v2/jira/v3"
	"github.com/ctreminiom/go-atlassian/v2/pkg/infra/models"
	"github.com/ctreminiom/go-atlassian/v2/service"
	"github.com/tidwall/gjson"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/atlassian"
)

// connectionImpl wraps a v2 or v3 Jira connector and provides a unified API.
type connectionImpl struct {
	connector service.Connector
	isV3      bool
}

// OpenFile implements scriptrt.FileSource.
func (c *connectionImpl) OpenFile(ctx context.Context, name string, internalID string) (io.ReadCloser, error) {
	req, err := c.NewRequest(ctx, http.MethodGet, internalID, "application/json", nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request for file: %w", err)
	}

	httpClient := c.GetHTTPClient()
	if httpClient == nil {
		return nil, fmt.Errorf("failed to get HTTP client")
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to get file: %w", err)
	}

	return resp.Body, nil
}

// IsV3 returns true if the underlying connector is a v3 client.
func (c *connectionImpl) IsV3() bool {
	return c.isV3
}

// Connector returns the underlying service.Connector for operations
// not covered by this wrapper.
func (c *connectionImpl) Connector() service.Connector {
	return c.connector
}

// APIVersion returns the API version (2 or 3) of the underlying client.
func (c *connectionImpl) APIVersion() int {
	if c.isV3 {
		return 3
	}
	return 2
}

// ============================================================================
// Core HTTP Methods (from service.Connector interface)
// ============================================================================

// NewRequest creates a new HTTP request. This method works identically for both v2 and v3.
func (c *connectionImpl) NewRequest(ctx context.Context, method, urlStr, contentType string, body interface{}) (*http.Request, error) {
	return c.connector.NewRequest(ctx, method, urlStr, contentType, body)
}

// Call executes an HTTP request and unmarshals the response. This method works identically for both v2 and v3.
func (c *connectionImpl) Call(request *http.Request, structure interface{}) (*models.ResponseScheme, error) {
	return c.connector.Call(request, structure)
}

// GetHTTPClient returns the underlying HTTP client.
// Works for both v2 and v3.
func (c *connectionImpl) GetHTTPClient() *http.Client {
	if v3Client, ok := c.connector.(*v3.Client); ok {
		if httpClient, ok := v3Client.HTTP.(*http.Client); ok {
			return httpClient
		}
	}
	if v2Client, ok := c.connector.(*v2.Client); ok {
		if httpClient, ok := v2Client.HTTP.(*http.Client); ok {
			return httpClient
		}
	}
	return nil
}

// ============================================================================
// Type Converters - v2 to v3
// ============================================================================

// ConvertIssueSearchJQLSchemeV2ToV3 converts a v2 JQL search result to v3 format.
// This allows consistent handling of search results regardless of API version.
//
// Note: IssueSearchJQLSchemeV2 and IssueSearchJQLScheme are structurally identical but different types.
// We convert by marshaling to JSON and unmarshaling to the target type.
// Additionally converts text content from Wiki Markup to ADF format.
func ConvertIssueSearchJQLSchemeV2ToV3(v2Result *models.IssueSearchJQLSchemeV2) (*models.IssueSearchJQLScheme, error) {
	if v2Result == nil {
		return nil, nil
	}

	// Marshal to JSON first
	data, err := json.Marshal(v2Result)
	if err != nil {
		return nil, err
	}

	// Convert Wiki Markup to ADF in the JSON data
	data, err = convertWikiMarkupToADFInJSON(data)
	if err != nil {
		return nil, err
	}

	// Unmarshal to v3 type
	var v3Result models.IssueSearchJQLScheme
	if err := json.Unmarshal(data, &v3Result); err != nil {
		return nil, err
	}

	return &v3Result, nil
}

// ConvertIssueSearchSchemeV2ToV3 converts a v2 search result (from Post endpoint) to v3 JQL format.
// This handles the difference between IssueSearchSchemeV2 (from /rest/api/2/search)
// and IssueSearchJQLScheme (from /rest/api/3/search/jql).
// Additionally converts text content from Wiki Markup to ADF format.
func ConvertIssueSearchSchemeV2ToV3(v2Result *models.IssueSearchSchemeV2) (*models.IssueSearchJQLScheme, error) {
	if v2Result == nil {
		return nil, nil
	}

	// Marshal to JSON first
	data, err := json.Marshal(v2Result)
	if err != nil {
		return nil, err
	}

	// Convert Wiki Markup to ADF in the JSON data
	data, err = convertWikiMarkupToADFInJSON(data)
	if err != nil {
		return nil, err
	}

	// Unmarshal to v3 JQL type
	var v3Result models.IssueSearchJQLScheme
	if err := json.Unmarshal(data, &v3Result); err != nil {
		return nil, err
	}

	return &v3Result, nil
}

// ConvertIssueCommentPageV2ToV3 converts a v2 comment page to Remediation Orchestrator's
// v3-shaped WorkItemCommentPageScheme. Wiki Markup bodies are converted to
// ADF along the way. The Remediation Orchestrator shape is used instead of upstream's
// IssueCommentPageScheme because it preserves jsdPublic as *bool. The
// upstream bool collapses "absent" and "false" into the same Go zero value.
func ConvertIssueCommentPageV2ToV3(v2Page *models.IssueCommentPageSchemeV2) (*atlassian.WorkItemCommentPageScheme, error) {
	if v2Page == nil {
		return nil, nil
	}

	// Marshal to JSON first
	data, err := json.Marshal(v2Page)
	if err != nil {
		return nil, err
	}

	// Convert Wiki Markup to ADF in the JSON data
	data, err = convertWikiMarkupToADFInJSON(data)
	if err != nil {
		return nil, err
	}

	var page atlassian.WorkItemCommentPageScheme
	if err := json.Unmarshal(data, &page); err != nil {
		return nil, err
	}

	return &page, nil
}

// ============================================================================
// Type Converters - v3 to v2
// ============================================================================

// convertWikiMarkupToADFInJSON converts Wiki Markup to ADF in JSON data.
// This works on the JSON representation before unmarshaling to final types.
// It finds all "body" and "description" fields that contain string values
// and converts them from Wiki Markup to ADF structure.
func convertWikiMarkupToADFInJSON(data []byte) ([]byte, error) {
	// Parse JSON into generic structure
	var obj interface{}
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil, err
	}

	// Convert Wiki Markup fields to ADF recursively
	convertWikiFieldsInObject(obj)

	// Marshal back to JSON
	return json.Marshal(obj)
}

// convertWikiFieldsInObject recursively finds and converts Wiki Markup fields to ADF.
// Only converts rich text fields in issue content, not metadata fields.
// Converts: issue description, comment body, environment
// Skips: issuetype.description, project.description, priority.description (metadata)
func convertWikiFieldsInObject(obj interface{}) {
	convertWikiFieldsInObjectWithContext(obj, []string{})
}

func convertWikiFieldsInObjectWithContext(obj interface{}, path []string) {
	switch v := obj.(type) {
	case map[string]interface{}:
		for key, value := range v {
			currentPath := append(path, key)

			// Only convert content fields, not metadata fields
			if shouldConvertField(currentPath, key) {
				// If it's a string, convert from Wiki Markup to ADF
				if wikiStr, ok := value.(string); ok {
					if adf, err := atlassian.WikiMarkupToADF(wikiStr); err == nil {
						v[key] = adf
					}
					// On error, keep original (best-effort)
				}
			} else {
				// Recursively process nested objects
				convertWikiFieldsInObjectWithContext(value, currentPath)
			}
		}
	case []interface{}:
		// Recursively process array elements
		for _, item := range v {
			convertWikiFieldsInObjectWithContext(item, path)
		}
	}
	// For primitive types, no conversion needed
}

// shouldConvertField determines if a field should be converted from Wiki Markup to ADF.
// Returns true only for issue content fields, not metadata.
func shouldConvertField(path []string, key string) bool {
	pathLen := len(path)

	// Comment body: issues[].fields.comment.comments[].body
	if key == "body" {
		return true
	}

	// Environment field: issues[].fields.environment
	if key == "environment" && pathLen >= 2 && path[pathLen-2] == "fields" {
		return true
	}

	// Issue description: issues[].fields.description
	// But NOT: issues[].fields.issuetype.description (metadata)
	//     NOT: issues[].fields.project.description (metadata)
	//     NOT: issues[].fields.priority.description (metadata)
	if key == "description" && pathLen >= 2 && path[pathLen-2] == "fields" {
		// Only convert if this is directly under fields, not under a nested object
		// Check if the grandparent is a known metadata object
		if pathLen >= 3 {
			grandparent := path[pathLen-3]
			// Skip metadata objects
			if grandparent == "issuetype" || grandparent == "project" ||
				grandparent == "priority" || grandparent == "status" ||
				grandparent == "resolution" || grandparent == "assignee" ||
				grandparent == "reporter" || grandparent == "creator" {
				return false
			}
		}
		return true
	}

	return false
}

// ConvertIssueMoveOptionsV3ToV2 converts v3 move options to v2 format.
// This allows using v3 types throughout the codebase even when calling v2 APIs.
// ADF content in v3 payload is automatically converted to Wiki Markup for v2 API.
func ConvertIssueMoveOptionsV3ToV2(v3Options *models.IssueMoveOptionsV3) (*models.IssueMoveOptionsV2, error) {
	if v3Options == nil {
		return nil, nil
	}

	// First, convert ADF fields to Wiki Markup
	converted, err := convertADFFieldsToWikiMarkup(v3Options)
	if err != nil {
		return nil, fmt.Errorf("failed to convert ADF fields: %w", err)
	}

	// Cast back to v3 options after conversion
	convertedV3, ok := converted.(*models.IssueMoveOptionsV3)
	if !ok {
		// If conversion changed the type, try to marshal/unmarshal
		data, err := json.Marshal(converted)
		if err != nil {
			return nil, err
		}
		convertedV3 = &models.IssueMoveOptionsV3{}
		if err := json.Unmarshal(data, convertedV3); err != nil {
			return nil, err
		}
	}

	v2Options := &models.IssueMoveOptionsV2{
		CustomFields: convertedV3.CustomFields,
		Operations:   convertedV3.Operations,
	}

	// Convert Fields from IssueScheme to IssueSchemeV2 using JSON marshaling
	if convertedV3.Fields != nil {
		data, err := json.Marshal(convertedV3.Fields)
		if err != nil {
			return nil, err
		}

		var v2Fields models.IssueSchemeV2
		if err := json.Unmarshal(data, &v2Fields); err != nil {
			return nil, err
		}

		v2Options.Fields = &v2Fields
	}

	return v2Options, nil
}

// ============================================================================
// Type Compatibility Notes
// ============================================================================
//
// Direct type conversion between v2 and v3 model types is not possible because:
// 1. IssueSchemeV2 and IssueScheme are distinct types (not aliases)
// 2. Nested types (comments, issues in search results) are also incompatible
// 3. Go's type system doesn't allow casting between these distinct struct types
//
// However, these types are JSON-compatible and have identical wire formats.
// We use JSON marshaling/unmarshaling to convert between types where needed.

// ============================================================================
// Content Format Conversion (ADF ↔ Wiki Markup)
// ============================================================================
//
// v3 API uses ADF (Atlassian Document Format) for rich text fields
// v2 API uses Jira Wiki Markup for rich text fields
//
// The connectionImpl automatically converts content based on the caller's client version:
// - v3 client always receives ADF format
// - v2 client always receives Wiki Markup format
//
// This ensures each client version receives content in its native format.

// convertADFFieldsToWikiMarkup recursively traverses a payload and converts any ADF
// document structures to Wiki Markup strings for v2 API compatibility.
// Rich text fields that typically contain ADF include: description, environment, comment body.
// Handles both map[string]interface{} and struct types by converting structs to maps first.
func convertADFFieldsToWikiMarkup(payload interface{}) (interface{}, error) {
	if payload == nil {
		return nil, nil
	}

	// First, check if we need to convert structs/pointers to maps
	// This is necessary because the payload might be a struct like *workItemUpdates
	switch v := payload.(type) {
	case map[string]interface{}:
		// Already a map, process it directly
		return convertADFInMap(v)

	case []interface{}:
		// Process array elements
		result := make([]interface{}, len(v))
		for i, val := range v {
			converted, err := convertADFFieldsToWikiMarkup(val)
			if err != nil {
				return nil, err
			}
			result[i] = converted
		}
		return result, nil

	case string, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		// Primitive types, return as-is
		return payload, nil

	default:
		// For structs and other types, marshal to JSON then unmarshal to map
		// This handles *workItemUpdates, *IssueCommentScheme, *CommentNodeScheme, etc.
		data, err := json.Marshal(payload)
		if err != nil {
			// If marshaling fails, return original (best-effort)
			return payload, nil
		}

		var asMap map[string]interface{}
		if err := json.Unmarshal(data, &asMap); err != nil {
			// If it's not a map-like structure, try as array
			var asArray []interface{}
			if err := json.Unmarshal(data, &asArray); err != nil {
				// Can't convert, return original
				return payload, nil
			}
			return convertADFFieldsToWikiMarkup(asArray)
		}

		return convertADFInMap(asMap)
	}
}

// convertADFInMap processes a map and converts any ADF documents to Wiki Markup
func convertADFInMap(m map[string]interface{}) (interface{}, error) {
	// Check if this is an ADF document (has "type": "doc")
	if typeVal, hasType := m["type"]; hasType {
		if typeStr, ok := typeVal.(string); ok && typeStr == "doc" {
			// This looks like an ADF document, convert it
			wiki, err := atlassian.ADFToWikiMarkup(m)
			if err != nil {
				// On error, return original (best-effort)
				return m, nil
			}
			return wiki, nil
		}
	}

	// Not an ADF doc, recursively process all fields
	result := make(map[string]interface{})
	for key, val := range m {
		converted, err := convertADFFieldsToWikiMarkup(val)
		if err != nil {
			return nil, err
		}
		result[key] = converted
	}
	return result, nil
}

// ============================================================================
// Issue Operations
// ============================================================================

// IssueSearchJQL performs a JQL search for issues.
// Returns issues matching the JQL query with specified fields and expansion.
// Always returns *models.IssueSearchJQLScheme regardless of API version.
//
// v2 results are automatically converted to v3 format using JSON marshaling.
// Text content (descriptions, comments, etc.) is converted from Wiki Markup to ADF.
//
// This ensures the returned data is always in v3 format (structure + content).
func (c *connectionImpl) IssueSearchJQL(ctx context.Context, jql string, fields []string, expand []string, maxResults int, startAt string) (*models.IssueSearchJQLScheme, *models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Search.SearchJQL(ctx, jql, fields, expand, maxResults, startAt)
	}

	// For v2 (Jira Server), use Post() which calls /rest/api/2/search
	// This endpoint is more widely supported than /search/jql in older Server versions
	v2Client := c.connector.(*v2.Client)

	// Convert startAt from string to int for Post() method
	startAtInt, err := strconv.Atoi(startAt)
	if err != nil {
		// If startAt is not a valid integer, default to 0
		startAtInt = 0
	}

	v2Result, resp, err := v2Client.Issue.Search.Post(ctx, jql, fields, expand, startAtInt, maxResults, "") //nolint:SA1019 // Older Jira Server versions lack the newer search.
	if err != nil {
		return nil, resp, err
	}

	// Convert v2 result to v3 format (structure + content)
	// This includes converting text fields from Wiki Markup to ADF
	v3Result, err := ConvertIssueSearchSchemeV2ToV3(v2Result)
	if err != nil {
		return nil, resp, err
	}

	return v3Result, resp, nil
}

// IssueGet GETs /rest/api/{v}/issue/{k} with the given fields. It reads the
// issue directly, so it finds an issue the JQL search index has not caught
// up with. Only structural fields are requested, which have the same shape
// in v2 and v3.
func (c *connectionImpl) IssueGet(ctx context.Context, issueKeyOrID string, fields []string) (*models.IssueScheme, *models.ResponseScheme, error) {
	v := 2
	if c.isV3 {
		v = 3
	}
	params := url.Values{}
	params.Set("fields", strings.Join(fields, ","))
	req, err := c.NewRequest(ctx, http.MethodGet,
		fmt.Sprintf("rest/api/%d/issue/%s?%s", v, issueKeyOrID, params.Encode()),
		"application/json", nil)
	if err != nil {
		return nil, nil, err
	}
	var issue models.IssueScheme
	resp, err := c.Call(req, &issue)
	if err != nil {
		return nil, resp, err
	}
	return &issue, resp, nil
}

// IssueMove transitions an issue to a new status.
// Calls the transition endpoint with the specified transition ID.
// Accepts v3 payload type and automatically converts to v2 format when needed.
func (c *connectionImpl) IssueMove(ctx context.Context, issueKeyOrID string, transitionID string, payload *models.IssueMoveOptionsV3) (*models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Move(ctx, issueKeyOrID, transitionID, payload)
	}

	// Convert v3 payload to v2 format
	v2Client := c.connector.(*v2.Client)
	v2Payload, err := ConvertIssueMoveOptionsV3ToV2(payload)
	if err != nil {
		return nil, err
	}

	return v2Client.Issue.Move(ctx, issueKeyOrID, transitionID, v2Payload)
}

// ============================================================================
// Comment Operations
// ============================================================================

// IssueCommentGets retrieves all comments for an issue with pagination.
// Returns paginated comments with optional expansions.
// Always returns *atlassian.WorkItemCommentPageScheme regardless of API version.
//
// The v3 path issues the request directly (rather than via go-atlassian's
// typed client) so the response can deserialize jsdPublic as *bool. Routing
// through go-atlassian's IssueCommentScheme would collapse "field absent"
// and "field=false" into the same zero value, breaking the read-side
// visibility filter for non-JSM connections.
//
// v2 results are converted to v3-shape (and Wiki Markup bodies to ADF) via
// ConvertIssueCommentPageV2ToV3.
func (c *connectionImpl) IssueCommentGets(ctx context.Context, issueKeyOrID string, orderBy string, expand []string, startAt, maxResults int) (*atlassian.WorkItemCommentPageScheme, *models.ResponseScheme, error) {
	if c.isV3 {
		params := url.Values{}
		if startAt > 0 {
			params.Set("startAt", strconv.Itoa(startAt))
		}
		if maxResults > 0 {
			params.Set("maxResults", strconv.Itoa(maxResults))
		}
		if orderBy != "" {
			params.Set("orderBy", orderBy)
		}
		if len(expand) > 0 {
			params.Set("expand", strings.Join(expand, ","))
		}
		endpoint := fmt.Sprintf("rest/api/3/issue/%s/comment", issueKeyOrID)
		if encoded := params.Encode(); encoded != "" {
			endpoint += "?" + encoded
		}
		req, err := c.NewRequest(ctx, http.MethodGet, endpoint, "application/json", nil)
		if err != nil {
			return nil, nil, err
		}
		var page atlassian.WorkItemCommentPageScheme
		resp, err := c.Call(req, &page)
		if err != nil {
			return nil, resp, err
		}
		return &page, resp, nil
	}

	// v2 client path
	v2Client := c.connector.(*v2.Client)
	v2Result, resp, err := v2Client.Issue.Comment.Gets(ctx, issueKeyOrID, orderBy, expand, startAt, maxResults)
	if err != nil {
		return nil, resp, err
	}

	// Convert v2 result to v3-shaped WorkItemCommentPageScheme.
	// This includes converting comment bodies from Wiki Markup to ADF.
	page, err := ConvertIssueCommentPageV2ToV3(v2Result)
	if err != nil {
		return nil, resp, err
	}

	return page, resp, nil
}

// IssueCommentAdd POSTs /rest/api/{v}/issue/{k}/comment with the comment
// payload. Used in place of update.comment.add inside an issue-update
// bundle: Atlassian Cloud silently drops `properties` from inline
// comment-add operations, but persists them when posted via this endpoint.
// Direct request preserves jsdPublic *bool and the patched Properties on
// the response — same reason IssueCommentGets bypasses the typed wrapper.
func (c *connectionImpl) IssueCommentAdd(ctx context.Context, issueKeyOrID string, comment any, expand []string) (*atlassian.WorkItemCommentScheme, *models.ResponseScheme, error) {
	v := 2
	if c.isV3 {
		v = 3
	}
	return c.issueCommentWrite(ctx, http.MethodPost,
		fmt.Sprintf("rest/api/%d/issue/%s/comment", v, issueKeyOrID),
		expand, comment)
}

// IssueCommentEdit PUTs /rest/api/{v}/issue/{k}/comment/{id} with the
// comment payload. Same direct-request rationale as IssueCommentAdd.
func (c *connectionImpl) IssueCommentEdit(ctx context.Context, issueKeyOrID, commentID string, comment any, expand []string) (*atlassian.WorkItemCommentScheme, *models.ResponseScheme, error) {
	v := 2
	if c.isV3 {
		v = 3
	}
	return c.issueCommentWrite(ctx, http.MethodPut,
		fmt.Sprintf("rest/api/%d/issue/%s/comment/%s", v, issueKeyOrID, commentID),
		expand, comment)
}

// issueCommentWrite is the shared body of IssueCommentAdd and IssueCommentEdit:
// build the URL with optional expand, send the comment as the request body,
// parse the response into the *bool-aware WorkItemCommentScheme. v2 bodies
// flow as Wiki Markup strings on both the request and response sides — the
// ADF the Remediation Orchestrator write path produces gets converted out, and the Wiki
// Markup Jira returns gets converted back to ADF on the way in.
func (c *connectionImpl) issueCommentWrite(ctx context.Context, method, endpoint string, expand []string, comment any) (*atlassian.WorkItemCommentScheme, *models.ResponseScheme, error) {
	if len(expand) > 0 {
		params := url.Values{}
		params.Set("expand", strings.Join(expand, ","))
		endpoint += "?" + params.Encode()
	}
	payload := comment
	if !c.isV3 {
		converted, err := convertADFFieldsToWikiMarkup(comment)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to convert ADF to Wiki Markup: %w", err)
		}
		payload = converted
	}
	req, err := c.NewRequest(ctx, method, endpoint, "application/json", payload)
	if err != nil {
		return nil, nil, err
	}
	var raw json.RawMessage
	resp, err := c.Call(req, &raw)
	if err != nil {
		return nil, resp, err
	}
	if !c.isV3 {
		converted, err := convertWikiMarkupToADFInJSON(raw)
		if err != nil {
			return nil, resp, err
		}
		raw = converted
	}
	var result atlassian.WorkItemCommentScheme
	if err := json.Unmarshal(raw, &result); err != nil {
		return nil, resp, err
	}
	return &result, resp, nil
}

// IssueCommentList POSTs /rest/api/3/comment/list with the given IDs. Cloud-only
// (Server/DC's v2 forked before this endpoint was added). Caller chunks at
// 1000 IDs per call (Jira's documented limit).
//
// Direct request rather than go-atlassian preserves jsdPublic as *bool —
// same reason IssueCommentGets bypasses the typed wrapper.
func (c *connectionImpl) IssueCommentList(ctx context.Context, commentIDs, expand []string) ([]*atlassian.WorkItemCommentScheme, *models.ResponseScheme, error) {
	if !c.isV3 {
		return nil, nil, fmt.Errorf("IssueCommentList requires a Jira Cloud (v3) connection")
	}
	params := url.Values{}
	if len(expand) > 0 {
		params.Set("expand", strings.Join(expand, ","))
	}
	endpoint := "rest/api/3/comment/list"
	if encoded := params.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	req, err := c.NewRequest(ctx, http.MethodPost, endpoint, "application/json", map[string]any{"ids": commentIDs})
	if err != nil {
		return nil, nil, err
	}
	var page struct {
		Values []*atlassian.WorkItemCommentScheme `json:"values"`
	}
	resp, err := c.Call(req, &page)
	if err != nil {
		return nil, resp, err
	}
	return page.Values, resp, nil
}

// ============================================================================
// Attachment Operations
// ============================================================================

// IssueAttachmentAdd uploads an attachment to an issue.
// Returns the created attachment metadata.
func (c *connectionImpl) IssueAttachmentAdd(ctx context.Context, issueKeyOrID, fileName string, file io.Reader) ([]*models.IssueAttachmentScheme, *models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Attachment.Add(ctx, issueKeyOrID, fileName, file)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Issue.Attachment.Add(ctx, issueKeyOrID, fileName, file)
}

// ============================================================================
// Property Operations
// ============================================================================

// IssuePropertySet sets a property on an issue.
// Properties are key-value pairs stored as metadata on issues.
func (c *connectionImpl) IssuePropertySet(ctx context.Context, issueKeyOrID, propertyKey string, payload interface{}) (*models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Property.Set(ctx, issueKeyOrID, propertyKey, payload)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Issue.Property.Set(ctx, issueKeyOrID, propertyKey, payload)
}

// IssuePropertyGets returns the keys of all properties for an issue.
func (c *connectionImpl) IssuePropertyGets(ctx context.Context, issueKeyOrID string) (*models.PropertyPageScheme, *models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Property.Gets(ctx, issueKeyOrID)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Issue.Property.Gets(ctx, issueKeyOrID)
}

// IssuePropertyGet returns the value of a single property on an issue.
func (c *connectionImpl) IssuePropertyGet(ctx context.Context, issueKeyOrID, propertyKey string) (*models.EntityPropertyScheme, *models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Property.Get(ctx, issueKeyOrID, propertyKey)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Issue.Property.Get(ctx, issueKeyOrID, propertyKey)
}

// ============================================================================
// Remote Link Operations
// ============================================================================

// IssueLinkRemoteGet retrieves a specific remote link by ID.
func (c *connectionImpl) IssueLinkRemoteGet(ctx context.Context, issueKeyOrID, linkID string) (*models.RemoteLinkScheme, *models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Link.Remote.Get(ctx, issueKeyOrID, linkID)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Issue.Link.Remote.Get(ctx, issueKeyOrID, linkID)
}

// IssueLinkRemoteCreate creates a new remote link on an issue.
// Returns the created link's identifier information.
func (c *connectionImpl) IssueLinkRemoteCreate(ctx context.Context, issueKeyOrID string, payload *models.RemoteLinkScheme) (*models.RemoteLinkIdentify, *models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Link.Remote.Create(ctx, issueKeyOrID, payload)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Issue.Link.Remote.Create(ctx, issueKeyOrID, payload)
}

// IssueLinkRemoteUpdate updates an existing remote link by ID.
func (c *connectionImpl) IssueLinkRemoteUpdate(ctx context.Context, issueKeyOrID, linkID string, payload *models.RemoteLinkScheme) (*models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Link.Remote.Update(ctx, issueKeyOrID, linkID, payload)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Issue.Link.Remote.Update(ctx, issueKeyOrID, linkID, payload)
}

// IssueLinkRemoteDeleteByID deletes a remote link by its ID.
func (c *connectionImpl) IssueLinkRemoteDeleteByID(ctx context.Context, issueKeyOrID, linkID string) (*models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Link.Remote.DeleteByID(ctx, issueKeyOrID, linkID)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Issue.Link.Remote.DeleteByID(ctx, issueKeyOrID, linkID)
}

// IssueLinkRemoteDeleteByGlobalID deletes a remote link by its global ID.
func (c *connectionImpl) IssueLinkRemoteDeleteByGlobalID(ctx context.Context, issueKeyOrID, globalID string) (*models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Link.Remote.DeleteByGlobalID(ctx, issueKeyOrID, globalID)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Issue.Link.Remote.DeleteByGlobalID(ctx, issueKeyOrID, globalID)
}

// ============================================================================
// Metadata Operations
// ============================================================================

// IssueMetadataFetchFieldMappings retrieves field metadata for creating issues.
// Returns field definitions and validation rules for a specific project and issue type.
func (c *connectionImpl) IssueMetadataFetchFieldMappings(ctx context.Context, projectID, issueTypeID string, startAt, maxResults int) (gjson.Result, *models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Issue.Metadata.FetchFieldMappings(ctx, projectID, issueTypeID, startAt, maxResults)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Issue.Metadata.FetchFieldMappings(ctx, projectID, issueTypeID, startAt, maxResults)
}

// ============================================================================
// Project Operations
// ============================================================================

// ProjectGet retrieves a project by key or ID.
// Returns project information including available issue types if expanded.
func (c *connectionImpl) ProjectGet(ctx context.Context, projectKeyOrID string, expand []string) (*models.ProjectScheme, *models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Project.Get(ctx, projectKeyOrID, expand)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Project.Get(ctx, projectKeyOrID, expand)
}

// ============================================================================
// Server Operations
// ============================================================================

// ServerInfo retrieves server information (version, build number, etc.).
func (c *connectionImpl) ServerInfo(ctx context.Context) (*models.ServerInformationScheme, *models.ResponseScheme, error) {
	if c.isV3 {
		v3Client := c.connector.(*v3.Client)
		return v3Client.Server.Info(ctx)
	}
	v2Client := c.connector.(*v2.Client)
	return v2Client.Server.Info(ctx)
}

// ============================================================================
// User Operations
// ============================================================================

// UserSearch returns the users whose display name or email address matches
// query. Cloud matches the query parameter; Server and Data Center match the
// username parameter, which also covers email addresses.
func (c *connectionImpl) UserSearch(ctx context.Context, query string) ([]*models.UserScheme, *models.ResponseScheme, error) {
	params := url.Values{}
	endpoint := "rest/api/2/user/search"
	if c.isV3 {
		endpoint = "rest/api/3/user/search"
		params.Set("query", query)
	} else {
		params.Set("username", query)
	}
	req, err := c.NewRequest(ctx, http.MethodGet, endpoint+"?"+params.Encode(), "application/json", nil)
	if err != nil {
		return nil, nil, err
	}
	var users []*models.UserScheme
	resp, err := c.Call(req, &users)
	if err != nil {
		return nil, resp, err
	}
	return users, resp, nil
}

// ============================================================================
// Issue Create/Update Operations
// ============================================================================

// IssueCreate creates a new issue with the given payload.
// Returns the created issue in v3 format regardless of API version.
// When calling v2 API, automatically converts ADF fields to Wiki Markup.
func (c *connectionImpl) IssueCreate(ctx context.Context, payload interface{}) (*models.IssueScheme, *models.ResponseScheme, error) {
	apiVersion := 3
	requestPayload := payload

	if !c.isV3 {
		apiVersion = 2
		// Convert ADF fields to Wiki Markup for v2 API
		converted, err := convertADFFieldsToWikiMarkup(payload)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to convert ADF to Wiki Markup: %w", err)
		}
		requestPayload = converted
	}

	req, err := c.NewRequest(ctx, http.MethodPost, fmt.Sprintf("rest/api/%d/issue", apiVersion), "", requestPayload)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create request: %w", err)
	}

	if c.isV3 {
		var issue models.IssueScheme
		resp, err2 := c.Call(req, &issue)
		return &issue, resp, err2
	}

	// v2 path: convert result to v3 format
	var issueV2 models.IssueSchemeV2
	resp, err2 := c.Call(req, &issueV2)
	if err2 != nil {
		return nil, resp, err2
	}

	// Convert v2 issue to v3 format (including Wiki Markup → ADF conversion)
	data, err := json.Marshal(issueV2)
	if err != nil {
		return nil, resp, err
	}

	// Convert Wiki Markup to ADF in the response
	data, err = convertWikiMarkupToADFInJSON(data)
	if err != nil {
		return nil, resp, err
	}

	var issue models.IssueScheme
	if err := json.Unmarshal(data, &issue); err != nil {
		return nil, resp, err
	}

	return &issue, resp, nil
}

// IssueUpdate updates an existing issue with the given payload.
// Returns the updated issue in v3 format regardless of API version.
// When calling v2 API, automatically converts ADF fields to Wiki Markup.
// v2 does not support ?returnIssue, so a separate GET is issued to fetch the result.
func (c *connectionImpl) IssueUpdate(ctx context.Context, issueKeyOrID string, payload interface{}) (*models.IssueScheme, *models.ResponseScheme, error) {
	if c.isV3 {
		req, err := c.NewRequest(ctx, http.MethodPut,
			fmt.Sprintf("rest/api/3/issue/%s?returnIssue=true", issueKeyOrID),
			"", payload)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create request: %w", err)
		}
		var issue models.IssueScheme
		resp, err := c.Call(req, &issue)
		if err != nil {
			return nil, resp, err
		}
		return &issue, resp, nil
	}

	// v2: convert ADF to Wiki Markup, PUT (no returnIssue), then GET the updated issue.
	converted, err := convertADFFieldsToWikiMarkup(payload)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to convert ADF to Wiki Markup: %w", err)
	}

	req, err := c.NewRequest(ctx, http.MethodPut,
		fmt.Sprintf("rest/api/2/issue/%s", issueKeyOrID),
		"", converted)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create request: %w", err)
	}

	resp, err := c.Call(req, nil)
	if err != nil {
		return nil, resp, fmt.Errorf("update failed: %w", err)
	}

	// v2 doesn't support ?returnIssue; fetch the updated issue separately.
	getReq, err := c.NewRequest(ctx, http.MethodGet,
		fmt.Sprintf("rest/api/2/issue/%s", issueKeyOrID),
		"application/json", nil)
	if err != nil {
		return nil, resp, fmt.Errorf("failed to create get request: %w", err)
	}

	var issueV2 models.IssueSchemeV2
	getResp, err := c.Call(getReq, &issueV2)
	if err != nil {
		return nil, getResp, err
	}

	// Convert v2 issue to v3 format (including Wiki Markup → ADF conversion).
	data, err := json.Marshal(issueV2)
	if err != nil {
		return nil, getResp, err
	}

	data, err = convertWikiMarkupToADFInJSON(data)
	if err != nil {
		return nil, getResp, err
	}

	var issue models.IssueScheme
	if err := json.Unmarshal(data, &issue); err != nil {
		return nil, getResp, err
	}

	return &issue, getResp, nil
}
