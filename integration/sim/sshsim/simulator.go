// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package sshsim

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"golang.org/x/crypto/ssh"
)

// SSHSimulator implements integration.ManagedSimulator for testing the SSH module.
type SSHSimulator struct {
	mu sync.Mutex

	// Configuration for the simulator
	HostKeySigner ssh.Signer                        // Server's private host key
	UserPasswords map[string]string                 // username -> password
	UserKeys      map[string]ssh.PublicKey          // username -> authorized public key
	Commands      map[*regexp.Regexp]CommandHandler // command regex pattern -> handler

	// Runtime state
	listener net.Listener
	Address  string // host:port where the server is listening
	verbose  bool   // Whether to enable verbose logging

	// SSH module two-phase execution state
	lastExecutedCommand     map[string]string                                                                                                                // activityDirectory -> user command (for Phase 2)
	lastExecutedEnvironment map[string]map[string]string                                                                                                     // activityDirectory -> command environment (for Phase 2)
	executionCounts         map[string]int                                                                                                                   // pattern -> execution count
	registeredCallbacks     map[string]func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool) // pattern -> callback
}

// CommandHandler defines how a specific command should be handled.
type CommandHandler struct {
	Stdout   string
	Stderr   string
	ExitCode int
	Delay    int // in seconds, to simulate long-running commands

	// StdinProcessor, if non-nil, is called with the received stdin.
	// Its return values override the static Stdout, Stderr, ExitCode fields.
	StdinProcessor StdinProcessorFunc
}

// StdinProcessorFunc defines the signature for dynamically handling a command based on stdin.
type StdinProcessorFunc func(stdin string) (stdout string, stderr string, exitCode int)

// NewSSHSimulator creates a new, unstarted SSHSimulator.
func NewSSHSimulator(verbose bool) (*SSHSimulator, error) {
	// Generate a new host key for each simulator instance for isolation.
	hostKey, err := generateHostKey()
	if err != nil {
		return nil, fmt.Errorf("failed to generate host key for SSH simulator: %w", err)
	}

	return &SSHSimulator{
		HostKeySigner:           hostKey,
		UserPasswords:           make(map[string]string),
		UserKeys:                make(map[string]ssh.PublicKey),
		Commands:                make(map[*regexp.Regexp]CommandHandler),
		verbose:                 verbose,
		lastExecutedCommand:     make(map[string]string),
		lastExecutedEnvironment: make(map[string]map[string]string),
		executionCounts:         make(map[string]int),
		registeredCallbacks:     make(map[string]func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool)),
	}, nil
}

// Start launches the SSH server.
func (s *SSHSimulator) Start(t *testing.T) (address string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.listener != nil {
		return s.Address, nil // Already started
	}

	config := &ssh.ServerConfig{
		// PasswordCallback is used when the client offers a password
		PasswordCallback: func(conn ssh.ConnMetadata, password []byte) (*ssh.Permissions, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			if p, ok := s.UserPasswords[conn.User()]; ok && p == string(password) {
				return nil, nil // successful auth
			}
			return nil, fmt.Errorf("password rejected for %q", conn.User())
		},
		// PublicKeyCallback is used when the client offers a public key
		PublicKeyCallback: func(conn ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			if authorizedKey, ok := s.UserKeys[conn.User()]; ok {
				if string(authorizedKey.Marshal()) == string(key.Marshal()) {
					return nil, nil // successful auth
				}
			}
			return nil, fmt.Errorf("public key rejected for %q", conn.User())
		},
	}
	config.AddHostKey(s.HostKeySigner)

	listener, err := net.Listen("tcp", "127.0.0.1:0") // Listen on a random port
	if err != nil {
		return "", fmt.Errorf("failed to listen for SSH connections: %w", err)
	}
	s.listener = listener
	s.Address = listener.Addr().String()

	t.Logf("SSH Simulator listening on %s", s.Address)

	go func() {
		for {
			nConn, err := s.listener.Accept()
			if err != nil {
				if strings.Contains(err.Error(), "use of closed network connection") {
					t.Logf("SSH Simulator listener closed.")
					return
				}
				t.Errorf("SSH Simulator failed to accept connection: %v", err)
				return
			}

			// Before use, a handshake must be performed on the incoming net.Conn.
			_, chans, reqs, err := ssh.NewServerConn(nConn, config)
			if err != nil {
				// This can happen if client disconnects early or auth fails during handshake
				t.Logf("SSH Simulator failed to handshake: %v", err)
				continue
			}
			// Discard global requests
			go ssh.DiscardRequests(reqs)

			// Service the incoming channels.
			go s.handleChannels(t, chans)
		}
	}()

	t.Cleanup(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.listener != nil {
			t.Logf("Closing SSH Simulator listener on %s", s.Address)
			s.listener.Close()
			s.listener = nil
		}
	})

	return s.Address, nil
}

// logf conditionally logs using t.Logf if verbose mode is enabled.
func (s *SSHSimulator) logf(t *testing.T, format string, v ...interface{}) {
	if s.verbose {
		t.Logf("SSH Simulator: "+format, v...)
	}
}

func (s *SSHSimulator) handleChannels(t *testing.T, chans <-chan ssh.NewChannel) {
	for newChannel := range chans {
		// We only support "session" channels.
		if newChannel.ChannelType() != "session" {
			newChannel.Reject(ssh.UnknownChannelType, "unknown channel type")
			s.logf(t, "Rejected channel type %s", newChannel.ChannelType())
			continue
		}
		s.logf(t, "Incoming channel: %s", newChannel.ChannelType())

		channel, requests, err := newChannel.Accept()
		if err != nil {
			t.Errorf("SSH Simulator: could not accept channel: %v", err)
			continue
		}

		// Handle requests for this channel in a new goroutine
		go func(in <-chan *ssh.Request) {
			var err error // Declare err once for this goroutine's scope
			for req := range in {
				s.logf(t, "Request type: %s, WantReply: %v, Payload len: %d", req.Type, req.WantReply, len(req.Payload))

				switch req.Type {
				case "exec":
					// Use defer to ensure channel cleanup happens reliably
					command := "<unknown>" // Initialize for defer logging
					defer func() {
						s.logf(t, "Closing channel after handling exec: '%s'", command)
						channel.Close()
					}()

					// Correctly parse the command from the payload
					var msg struct {
						Command string
					}
					if err = ssh.Unmarshal(req.Payload, &msg); err != nil {
						t.Errorf("SSH Simulator: Failed to unmarshal exec payload: %v", err)
						if req.WantReply {
							req.Reply(false, []byte("failed to parse command"))
						}
						return // Exit this goroutine
					}
					command = msg.Command // Assign actual command for logging
					s.logf(t, "Parsed exec command: '%s'", command)

					// Handle stdin sequentially *before* processing the command response
					var stdinContent string
					if command == "bash -s" { // Always read stdin if the command expects it
						s.logf(t, "Reading stdin for '%s'...", command)
						var stdinBytes []byte
						stdinBytes, err = io.ReadAll(channel) // This blocks until client closes stdin pipe (EOF)
						if err != nil && err != io.EOF {
							t.Errorf("SSH Simulator: Failed to read stdin for '%s': %v", command, err)
							channel.SendRequest("exit-status", false, ssh.Marshal(&struct{ uint32 }{uint32(1)}))
							return // Exit this goroutine
						}
						stdinContent = string(stdinBytes)
						s.logf(t, "Finished reading stdin for '%s' (%d bytes).", command, len(stdinContent))
					}

					// Now that stdin (if any) is read, find handler and determine response
					finalStdout := ""
					finalStderr := ""
					finalExitCode := 127 // Default exit code for unknown command

					if command == "bash -s" && stdinContent != "" {
						// Handle SSH module's two-phase execution model
						finalStdout, finalStderr, finalExitCode = s.handleSSHManagementScript(t, stdinContent)
					} else {
						// Handle regular command execution
						s.mu.Lock()
						var cmdHandler CommandHandler
						var ok bool
						// Iterate through regex patterns to find a match
						for pattern, handler := range s.Commands {
							if pattern.MatchString(command) {
								cmdHandler = handler
								ok = true
								break
							}
						}
						s.mu.Unlock()

						if ok {
							if cmdHandler.StdinProcessor != nil {
								s.logf(t, "Using StdinProcessor for command '%s'", command)
								// Call the processor with the actual stdin read previously
								finalStdout, finalStderr, finalExitCode = cmdHandler.StdinProcessor(stdinContent)
							} else {
								// Use static fields if no processor
								s.logf(t, "Using static handler fields for command '%s'", command)
								finalStdout = cmdHandler.Stdout
								finalStderr = cmdHandler.Stderr
								finalExitCode = cmdHandler.ExitCode
							}
						} else {
							s.logf(t, "No handler found for command '%s'. Sending command not found.", command)
							finalStderr = fmt.Sprintf("command not found: %s\n", command)
							// finalExitCode remains 127
						}
					}

					// Send response back to the client
					s.logf(t, "Sending response for '%s'. ExitCode: %d", command, finalExitCode)
					if finalStdout != "" {
						s.logf(t, "Writing stdout (%d bytes)", len(finalStdout))
						_, err = channel.Write([]byte(finalStdout))
						if err != nil {
							t.Errorf("SSH Simulator: Failed to write stdout: %v", err)
						}
					}
					if finalStderr != "" {
						s.logf(t, "Writing stderr (%d bytes)", len(finalStderr))
						_, err = channel.Stderr().Write([]byte(finalStderr))
						if err != nil {
							t.Errorf("SSH Simulator: Failed to write stderr: %v", err)
						}
					}

					// Send exit status *before* closing write
					s.logf(t, "Sending exit-status: %d", finalExitCode)
					_, err = channel.SendRequest("exit-status", false, ssh.Marshal(&struct{ uint32 }{uint32(finalExitCode)}))
					if err != nil {
						t.Errorf("SSH Simulator: Failed to send exit-status: %v", err)
					}

					// Close the channel's write-side to signal EOF to the client reading stdout/stderr.
					s.logf(t, "Closing write side of channel.")
					err = channel.CloseWrite()
					if err != nil {
						s.logf(t, "Error closing channel write: %v", err)
					}

					// Acknowledge the original "exec" request
					if req.WantReply {
						s.logf(t, "Replying to exec request.")
						req.Reply(true, nil)
					}
					return // Exit handler goroutine for this exec request

				case "shell":
					s.logf(t, "Shell request received, rejecting for now.")
					if req.WantReply {
						req.Reply(false, []byte("shell not supported"))
					}
				case "pty-req":
					s.logf(t, "PTY request received, accepting.")
					if req.WantReply {
						req.Reply(true, nil)
					}
				case "env":
					s.logf(t, "Env request received: %s", string(req.Payload))
					if req.WantReply {
						req.Reply(true, nil)
					}
				default:
					s.logf(t, "Unsupported request type: %s", req.Type)
					if req.WantReply {
						req.Reply(false, nil)
					}
				}
			}
		}(requests)
	}
}

// GetModuleConfigSnippet provides the TOML string snippet for the SSH module.
func (s *SSHSimulator) GetModuleConfigSnippet(address string) (moduleBasename string, configSnippet string, err error) {
	// For testing, we'll often use AllowInsecureHostKey unless a specific test
	// is for known_hosts functionality. The simulator generates a new host key each time.
	// Tests needing known_hosts will have to write the simulator's public key to a temp file.
	// For simplicity in general config, default to allow_insecure_host_key = true
	// and let tests override with a full config snippet if they need known_hosts.

	// A unique module name for each simulator instance to avoid conflicts in tests
	// if multiple SSH simulators are used. We can use a part of the address or a counter.
	// For now, let's use a fixed basename and assume tests will manage uniqueness if needed.
	moduleBasename = "ssh"

	// Basic config snippet. Tests can make it more specific.
	// Ensure user is set, as it's required by the module.
	sb := strings.Builder{}
	sb.WriteString("user = \"testuser\" # Default user for simulator, tests should set their own auth\n")
	sb.WriteString("allow_insecure_host_key = true # Simulator uses dynamic host keys\n")
	sb.WriteString("# To test specific auth methods, configure them here:\n")
	sb.WriteString("# use_ssh_agent = false\n")
	sb.WriteString("# private_key_path = \"/path/to/test/key\"\n")
	sb.WriteString("password = \"testpassword\"\n")

	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", "", fmt.Errorf("invalid address format for SSH simulator: %w", err)
	}
	sb.WriteString("default_port = \"" + port + "\"\n")

	return moduleBasename, sb.String(), nil
}

// Helper function to generate an SSH host key (e.g., RSA)
func generateHostKey() (ssh.Signer, error) {
	// Dynamically generate an ed25519 key pair for the host key.
	// This ensures each simulator instance has a unique key and avoids
	// reliance on specific test files.
	_, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("failed to generate ed25519 host key: %w", err)
	}

	signer, err := ssh.NewSignerFromKey(privateKey)
	if err != nil {
		return nil, fmt.Errorf("failed to create signer from generated host key: %w", err)
	}
	return signer, nil
}

// AddUserPassword configures a username and password for authentication.
func (s *SSHSimulator) AddUserPassword(user, password string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.UserPasswords[user] = password
}

// AddUserPublicKey configures a username and authorized public key for authentication.
func (s *SSHSimulator) AddUserPublicKey(user string, pubKey ssh.PublicKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.UserKeys[user] = pubKey
}

// AddCommandHandler configures a handler for a specific command pattern.
func (s *SSHSimulator) AddCommandHandler(commandPattern string, handler CommandHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pattern := regexp.MustCompile(commandPattern)
	s.Commands[pattern] = handler
}

// GetHostPublicKey returns the public key of the simulator's host key.
func (s *SSHSimulator) GetHostPublicKey() ssh.PublicKey {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.HostKeySigner != nil {
		return s.HostKeySigner.PublicKey()
	}
	return nil
}

func (s *SSHSimulator) RegisterExecution(pattern *regexp.Regexp, callback func(statement string, envVars map[string]string, count int) (exitCode int, stdout string, stderr string, fatal bool)) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Handle nil pattern (catch-all) by using a pattern that matches everything
	if pattern == nil {
		pattern = regexp.MustCompile(".*")
	}

	patternStr := pattern.String()

	// Store the callback for direct access
	s.registeredCallbacks[patternStr] = callback

	// Create a simple CommandHandler without StdinProcessor since we'll handle the callback directly
	s.Commands[pattern] = CommandHandler{}
	return nil
}

// handleSSHManagementScript processes the SSH module's management scripts and determines
// whether this is Phase 1 (command execution) or Phase 2 (output extraction).
func (s *SSHSimulator) handleSSHManagementScript(t *testing.T, script string) (stdout string, stderr string, exitCode int) {
	// Detect which phase we're in based on script content
	if strings.Contains(script, "# Print the stdout and stderr.") {
		// Phase 2: Output extraction - return the actual command outputs
		activityDir := s.extractActivityDirectory(script)

		// Retrieve the command that was executed in Phase 1
		s.mu.Lock()
		userCommand, exists := s.lastExecutedCommand[activityDir]
		environment := s.lastExecutedEnvironment[activityDir]
		s.mu.Unlock()

		if !exists {
			userCommand = "default_command"
		}
		s.logf(t, "Phase 2: Using command '%s'", userCommand)
		return s.executeUserCommandHandler(t, userCommand, environment, false) // false = return outputs
	} else if strings.Contains(script, "# If the cmd.pid file doesn't exist, then the command hasn't been launched yet.") {
		// Phase 1: Command execution - return the exit code as stdout
		userCommand, environment, err := extractUserInvocationFromScript(script)
		if err != nil {
			return "", "failed to parse command environment", 1
		}
		activityDir := s.extractActivityDirectory(script)
		s.logf(t, "Phase 1: Extracted command '%s'", userCommand)

		// Store the command for Phase 2
		s.mu.Lock()
		s.lastExecutedCommand[activityDir] = userCommand
		s.lastExecutedEnvironment[activityDir] = environment
		s.mu.Unlock()

		return s.executeUserCommandHandler(t, userCommand, environment, true) // true = return exit code
	} else {
		// Unknown script type
		return "", "unknown management script", 1
	}
}

func extractUserInvocationFromScript(script string) (string, map[string]string, error) {
	body, ok := extractInlinedCommandBody(script)
	if !ok {
		return "", nil, fmt.Errorf("inlined command body not found")
	}

	lines := strings.Split(body, "\n")
	if len(lines) > 0 && lines[0] == "set --" {
		return parseEncodedUserInvocation(lines)
	}
	return parseLegacyUserInvocation(lines)
}

func extractInlinedCommandBody(script string) (string, bool) {
	lines := strings.Split(script, "\n")
	start := -1
	for i, line := range lines {
		if start < 0 && strings.Contains(line, "<<'INLINED_COMMAND_BODY'") {
			start = i + 1
			continue
		}
		if start >= 0 && line == "INLINED_COMMAND_BODY" {
			return strings.Join(lines[start:i], "\n"), true
		}
	}
	return "", false
}

var (
	encodedEnvironmentDecoderPattern = regexp.MustCompile(`^if ! _maestro_environment_decoded="\$\(printf '%s' '([A-Za-z0-9+/]*={0,2})' \| base64 -d && printf x\)"; then$`)
	encodedEnvironmentExportPattern  = regexp.MustCompile(`^export -- "([A-Za-z_][A-Za-z0-9_]*)=\$\{([1-9][0-9]*)\}"$`)
)

func parseEncodedUserInvocation(lines []string) (string, map[string]string, error) {
	index := skipEmptyLines(lines, 1)
	var values []string
	for index < len(lines) {
		match := encodedEnvironmentDecoderPattern.FindStringSubmatch(lines[index])
		if match == nil {
			break
		}
		if !matchExactLines(lines, index+1,
			"\tunset _maestro_environment_decoded",
			"\tset --",
			"\tprintf '%s\\n' 'failed to decode command environment' >&2",
			"\texit 1",
			"fi",
			`set -- "$@" "${_maestro_environment_decoded%x}"`,
		) {
			return "", nil, fmt.Errorf("malformed encoded environment decoder")
		}
		decoded, err := base64.StdEncoding.DecodeString(match[1])
		if err != nil {
			return "", nil, fmt.Errorf("malformed encoded environment value")
		}
		if bytes.IndexByte(decoded, 0) >= 0 {
			return "", nil, fmt.Errorf("unsupported encoded environment value")
		}
		values = append(values, string(decoded))
		index = skipEmptyLines(lines, index+7)
	}

	if !matchExactLines(lines, index,
		"unset _maestro_environment_decoded",
		"# Export only after every decode succeeds so caller-controlled variables cannot",
		"# change decoder lookup or process behavior.",
	) {
		return "", nil, fmt.Errorf("malformed encoded environment export header")
	}
	index = skipEmptyLines(lines, index+3)

	names := make([]string, 0, len(values))
	seenNames := make(map[string]struct{}, len(values))
	for index < len(lines) {
		match := encodedEnvironmentExportPattern.FindStringSubmatch(lines[index])
		if match == nil {
			break
		}
		valueIndex, err := strconv.Atoi(match[2])
		if err != nil || valueIndex != len(names)+1 {
			return "", nil, fmt.Errorf("malformed encoded environment export index")
		}
		if _, exists := seenNames[match[1]]; exists {
			return "", nil, fmt.Errorf("duplicate encoded environment export")
		}
		seenNames[match[1]] = struct{}{}
		names = append(names, match[1])
		index = skipEmptyLines(lines, index+1)
	}
	if len(names) != len(values) || index >= len(lines) || lines[index] != "set --" {
		return "", nil, fmt.Errorf("malformed encoded environment export section")
	}

	command := normalizeUserCommand(lines[index+1:])
	if command == "" {
		return "", nil, fmt.Errorf("empty encoded user command")
	}
	environment := make(map[string]string, len(names))
	for i, name := range names {
		environment[name] = values[i]
	}
	return command, environment, nil
}

func parseLegacyUserInvocation(lines []string) (string, map[string]string, error) {
	environment := make(map[string]string)
	index := 0
	for index < len(lines) {
		export := strings.TrimSpace(lines[index])
		if export == "" {
			index++
			continue
		}
		if !strings.HasPrefix(export, "export ") {
			break
		}
		name, encodedValue, ok := strings.Cut(strings.TrimPrefix(export, "export "), "=")
		if !ok || name == "" {
			return "", nil, fmt.Errorf("malformed legacy environment export")
		}
		value, err := strconv.Unquote(encodedValue)
		if err != nil {
			value = encodedValue
		}
		environment[name] = value
		index++
	}
	command := normalizeUserCommand(lines[index:])
	if command == "" {
		return "", nil, fmt.Errorf("empty legacy user command")
	}
	return command, environment, nil
}

func matchExactLines(lines []string, index int, expected ...string) bool {
	if index+len(expected) > len(lines) {
		return false
	}
	for i, line := range expected {
		if lines[index+i] != line {
			return false
		}
	}
	return true
}

func skipEmptyLines(lines []string, index int) int {
	for index < len(lines) && lines[index] == "" {
		index++
	}
	return index
}

func normalizeUserCommand(lines []string) string {
	commandLines := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			commandLines = append(commandLines, trimmed)
		}
	}
	return strings.Join(commandLines, " ")
}

// extractActivityDirectory extracts the activity directory from the management script.
// This is used to correlate Phase 1 and Phase 2 executions.
func (s *SSHSimulator) extractActivityDirectory(script string) string {
	// Look for patterns like "{{.ActivityDirectory}}" or direct paths
	lines := strings.Split(script, "\n")
	for _, line := range lines {
		// Look for directory references in cat commands or file paths
		if strings.Contains(line, "cat \"") && strings.Contains(line, "/cmd.out") {
			// Extract from: cat "0198f3ae-e69b-7d50-9648-2a153aa09728/37/cmd.out"
			start := strings.Index(line, "cat \"") + 5
			end := strings.Index(line[start:], "/cmd.out")
			if end > 0 {
				return line[start : start+end]
			}
		}
		// Look for directory references in other commands
		if strings.Contains(line, "mkdir -p \"") {
			start := strings.Index(line, "mkdir -p \"") + 10
			end := strings.Index(line[start:], "\"")
			if end > 0 {
				return line[start : start+end]
			}
		}
	}
	return "unknown_activity_dir"
}

// executeUserCommandHandler finds and executes the registered command handler for the user command.
// If returnExitCode is true, returns the exit code as stdout (Phase 1).
// If returnExitCode is false, returns the actual outputs (Phase 2).
func (s *SSHSimulator) executeUserCommandHandler(t *testing.T, userCommand string, environment map[string]string, returnExitCode bool) (stdout string, stderr string, exitCode int) {
	// Find a matching command handler
	var cmdHandler CommandHandler
	var found bool
	var matchedPattern string
	var catchAllHandler CommandHandler
	var hasCatchAll bool

	s.mu.Lock()
	// First pass: check all non-catch-all patterns
	for pattern, handler := range s.Commands {
		patternStr := pattern.String()

		if patternStr == ".*" {
			// Save catch-all for later
			catchAllHandler = handler
			hasCatchAll = true
			continue
		}

		if pattern.MatchString(userCommand) {
			cmdHandler = handler
			found = true
			matchedPattern = patternStr
			break
		}
	}

	// If no specific pattern matched, use catch-all
	if !found && hasCatchAll {
		cmdHandler = catchAllHandler
		found = true
		matchedPattern = ".*"
	}
	s.mu.Unlock() // Release mutex before executing handler

	if !found {
		if returnExitCode {
			return "127", "", 0 // Return exit code 127 as stdout, but SSH session succeeds
		}
		return "", "command not found", 127
	}

	s.logf(t, "Matched pattern '%s'", matchedPattern)

	// Execute the handler and increment count only in Phase 2 (when returning actual outputs)
	var handlerStdout, handlerStderr string
	var handlerExitCode int

	// Check if this is a registered callback (from RegisterExecution)
	if callback, exists := s.registeredCallbacks[matchedPattern]; exists {
		// Only increment count in Phase 2 (when we're returning actual outputs)
		var count int
		if !returnExitCode {
			s.mu.Lock()
			s.executionCounts[matchedPattern]++
			count = s.executionCounts[matchedPattern]
			s.mu.Unlock()
		} else {
			s.mu.Lock()
			count = s.executionCounts[matchedPattern] + 1 // Preview what the count will be in Phase 2
			s.mu.Unlock()
		}

		exitCode, stdout, stderr, _ := callback(userCommand, environment, count)
		handlerStdout, handlerStderr, handlerExitCode = stdout, stderr, exitCode
	} else if cmdHandler.StdinProcessor != nil {
		// Fallback for manually added StdinProcessor handlers
		handlerStdout, handlerStderr, handlerExitCode = cmdHandler.StdinProcessor(userCommand)
	} else {
		// Static handler
		handlerStdout = cmdHandler.Stdout
		handlerStderr = cmdHandler.Stderr
		handlerExitCode = cmdHandler.ExitCode
	}

	if returnExitCode {
		// Phase 1: Return the exit code as stdout (what the management script prints)
		return fmt.Sprintf("%d", handlerExitCode), "", 0
	} else {
		// Phase 2: Return the actual command outputs
		return handlerStdout, handlerStderr, 0 // SSH session always succeeds in Phase 2
	}
}
