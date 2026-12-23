package mcpgateway

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/szymonrychu/any-agents-session-operator/api/v1alpha1"
)

// toolName are the characters MCP gives tool names, plus ':'. A name with anything else is never
// offered or forwarded: a server could read it as another name.
var toolName = regexp.MustCompile(`^[A-Za-z0-9_.:/-]{1,128}$`)

type rename struct{ name, description string }

// policy is what one Agent may do with the tools of one server.
type policy struct {
	allowed map[string]bool // nil allows every tool
	// Keys of denied, blocked and reserved are lower case: a server may ignore the case.
	denied map[string]bool
	// blocked are server tools whose override is ambiguous.
	blocked map[string]bool
	// reserved are names that stand for no server tool of their own.
	reserved map[string]bool
	renamed  map[string]rename // by server tool
	byNew    map[string]string // new name to server tool
}

// newPolicy of ref, with the overrides of the Agent for that server and the tools the server
// listed last, nil while it never listed any.
func newPolicy(ref v1alpha1.McpServerRef, overrides []v1alpha1.McpToolOverrideSpec, known []string) policy {
	p := policy{
		denied: map[string]bool{}, blocked: map[string]bool{}, reserved: map[string]bool{},
		renamed: map[string]rename{}, byNew: map[string]string{},
	}
	if ref.AllowedTools != nil {
		p.allowed = map[string]bool{}
		for _, t := range *ref.AllowedTools {
			p.allowed[string(t)] = true
		}
	}
	for _, t := range ref.DeniedTools {
		p.denied[strings.ToLower(string(t))] = true
	}
	for i, why := range conflicts(overrides, known) {
		o := overrides[i]
		tool, name := string(o.Tool), string(o.Name)
		if name == "" {
			name = tool
		}
		lowTool, lowName := strings.ToLower(tool), strings.ToLower(name)
		if why != "" || (known != nil && !slices.Contains(known, tool)) {
			p.blocked[lowTool] = true
			if !slices.Contains(known, name) {
				p.reserved[lowName] = true
			}
			continue
		}
		p.renamed[tool] = rename{name: name, description: o.Description}
		if name != tool {
			p.byNew[name] = tool
			p.reserved[lowName], p.reserved[lowTool] = true, true
		}
	}
	return p
}

// conflicts says for each override of one server why it cannot be applied beside the others, or
// nothing. known are the tools the server listed last.
func conflicts(overrides []v1alpha1.McpToolOverrideSpec, known []string) []string {
	tools, names := map[string]int{}, map[string]int{}
	for _, o := range overrides {
		tools[strings.ToLower(string(o.Tool))]++
		if o.Name != "" {
			names[strings.ToLower(string(o.Name))]++
		}
	}
	out := make([]string, len(overrides))
	for i, o := range overrides {
		tool, name := string(o.Tool), string(o.Name)
		if name == "" {
			name = tool
		}
		lowTool, lowName := strings.ToLower(tool), strings.ToLower(name)
		taken := func(k string) bool { return k != tool && strings.EqualFold(k, name) }
		switch {
		case tools[lowTool] > 1:
			out[i] = fmt.Sprintf("two overrides for the tool %q", tool)
		case !toolName.MatchString(name):
			out[i] = fmt.Sprintf("%q cannot be the name of a tool", name)
		case name == tool:
		case names[lowName] > 1:
			out[i] = fmt.Sprintf("two overrides give the name %q", name)
		case slices.ContainsFunc(known, taken) || (lowName != lowTool && tools[lowName] > 0):
			out[i] = fmt.Sprintf("the name %q is used by another tool", name)
		}
	}
	return out
}

// offer returns the name and, if replaced, the description under which the agent sees the server
// tool, and false when it may not use it.
func (p policy) offer(tool string) (name, description string, ok bool) {
	low := strings.ToLower(tool)
	if !toolName.MatchString(tool) || p.blocked[low] || p.denied[low] || (p.allowed != nil && !p.allowed[tool]) {
		return "", "", false
	}
	if r, ok := p.renamed[tool]; ok {
		return r.name, r.description, true
	}
	if p.reserved[low] {
		return "", "", false
	}
	return tool, "", true
}

// call returns the server tool the agent means with name, and false unless it is offered so.
func (p policy) call(name string) (string, bool) {
	tool, ok := p.byNew[name]
	if !ok {
		tool = name
	}
	offered, _, ok := p.offer(tool)
	return tool, ok && offered == name
}
