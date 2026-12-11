package catalog

import (
	"fmt"
	"strings"
)

// officialOrgList is OpenFace's curated allowlist of canonical AI labs, research institutions,
// open dataset publishers, and well-known quantization maintainers.
var officialOrgList = []string{
	"01-ai",
	"BAAI",
	"ByteDance",
	"CohereForAI",
	"CohereLabs",
	"CompVis",
	"EleutherAI",
	"FacebookAI",
	"HuggingFaceFW",
	"HuggingFaceH4",
	"HuggingFaceTB",
	"LGAI-EXAONE",
	"LiquidAI",
	"McGill-NLP",
	"MiniMaxAI",
	"NousResearch",
	"PaddlePaddle",
	"PleIAs",
	"Qwen",
	"RedHatAI",
	"ResembleAI",
	"Salesforce",
	"ServiceNow-AI",
	"Systran",
	"THUDM",
	"Tongyi-MAI",
	"Ultralytics",
	"Wan-AI",
	"allenai",
	"apple",
	"argilla",
	"baidu",
	"bartowski",
	"bigcode",
	"bigscience",
	"black-forest-labs",
	"databricks",
	"deepseek-ai",
	"facebook",
	"ggml-org",
	"google",
	"google-bert",
	"google-t5",
	"hexgrad",
	"ibm-granite",
	"inclusionAI",
	"internlm",
	"kyutai",
	"lerobot",
	"livecodebench",
	"meta-llama",
	"meta-models",
	"microsoft",
	"mistralai",
	"mlx-community",
	"moonshotai",
	"mosaicml",
	"nomic-ai",
	"nvidia",
	"open-r1",
	"open-thoughts",
	"openai",
	"openai-community",
	"openbmb",
	"openeurollm",
	"princeton-nlp",
	"prism-ml",
	"runwayml",
	"sentence-transformers",
	"stabilityai",
	"stepfun-ai",
	"swe-bench",
	"tencent",
	"thinkingmachines",
	"tiiuae",
	"unsloth",
	"wikimedia",
	"zai-org",
}

var (
	officialOrgExact map[string]string // lower(org) -> canonical org
	officialOrgSkel  map[string]string // skeleton(org) -> canonical org
)

func init() {
	officialOrgExact = make(map[string]string, len(officialOrgList))
	officialOrgSkel = make(map[string]string, len(officialOrgList))
	for _, org := range officialOrgList {
		officialOrgExact[strings.ToLower(org)] = org
		officialOrgSkel[orgSkeleton(org)] = org
	}
}

// OfficialOrgs returns a copy of the curated official organization allowlist.
func OfficialOrgs() []string {
	out := make([]string, len(officialOrgList))
	copy(out, officialOrgList)
	return out
}

// IsOfficialOrg returns true if the organization prefix of repoID (org/name) is on
// OpenFace's curated Official Org allowlist (case-insensitive exact match).
func IsOfficialOrg(repoID string) bool {
	org := strings.ToLower(repoOrgPrefix(repoID))
	if org == "" {
		return false
	}
	_, ok := officialOrgExact[org]
	return ok
}

// CheckTyposquat checks whether the organization prefix of repoID looks suspiciously like
// an Official Org (homoglyph / separator spoofing or edit distance 1-2) without being an
// exact allowlisted org. Returns the matched official org, edit distance, and whether it
// should be flagged/rejected as a potential typosquat.
func CheckTyposquat(repoID string) (lookalike string, distance int, isSquat bool) {
	org := repoOrgPrefix(repoID)
	if org == "" {
		return "", 0, false
	}
	lower := strings.ToLower(org)
	if _, ok := officialOrgExact[lower]; ok {
		return "", 0, false
	}

	// 1. Skeleton match catches separator tricks (deepseek_ai, open-ai), homoglyphs (g00gle),
	// and impersonation suffixes like "<official>-official" or "<official>official".
	skel := orgSkeleton(org)
	if canonical, ok := officialOrgSkel[skel]; ok {
		return canonical, 1, true
	}
	officialSuffix := orgSkeleton("official")
	if strings.HasSuffix(skel, officialSuffix) {
		base := strings.TrimSuffix(skel, officialSuffix)
		if canonical, ok := officialOrgSkel[base]; ok {
			return canonical, 1, true
		}
	}

	// 2. Bounded Levenshtein distance against both raw lowercase and skeleton forms.
	bestOrg := ""
	bestDist := 99
	for _, canonical := range officialOrgList {
		cLower := strings.ToLower(canonical)
		cSkel := orgSkeleton(canonical)
		d := minInt(levenshtein(lower, cLower), levenshtein(skel, cSkel))
		if d == 0 {
			return canonical, 1, true
		}
		maxDist := 2
		if len(cSkel) <= 5 {
			maxDist = 1
		}
		if d <= maxDist && d < bestDist {
			bestDist = d
			bestOrg = canonical
		}
	}
	if bestOrg != "" {
		return bestOrg, bestDist, true
	}
	return "", 0, false
}

// TyposquatError returns a formatted rejection error if repoID looks like a typosquatting org.
func TyposquatError(repoID string) error {
	if lookalike, _, isSquat := CheckTyposquat(repoID); isSquat {
		return fmt.Errorf("catalog: rejected potential typosquatting organization %q (looks like official organization %q; verify exact spelling)",
			repoOrgPrefix(repoID), lookalike)
	}
	return nil
}

// orgSkeleton normalizes an org string by lowercasing, stripping separators (-/_/.),
// and folding common visual homoglyphs (0->o, 1/l/I->i, 3->e, 5->s, rn->m) for spoof detection.
func orgSkeleton(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.ReplaceAll(s, "rn", "m")
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch r {
		case '-', '_', '.', ' ':
			continue
		case '0':
			b.WriteByte('o')
		case '1', 'l':
			b.WriteByte('i')
		case '3':
			b.WriteByte('e')
		case '5':
			b.WriteByte('s')
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

func levenshtein(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	la, lb := len(ra), len(rb)
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}
	prev := make([]int, lb+1)
	curr := make([]int, lb+1)
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		for j := 1; j <= lb; j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			del := prev[j] + 1
			ins := curr[j-1] + 1
			sub := prev[j-1] + cost
			curr[j] = minInt(del, minInt(ins, sub))
		}
		prev, curr = curr, prev
	}
	return prev[lb]
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
