package catalog

import (
	"strings"
	"testing"

	"github.com/openface-ai/openface/pkg/manifest"
)

func TestOfficialOrgAllowlistAndTyposquatting(t *testing.T) {
	official := []string{
		"Qwen/Qwen4-35B-A3B",
		"qwen/qwen3-0.6b-fp8",
		"deepseek-ai/DeepSeek-V4-Pro",
		"google/gemma-4-31B-it",
		"openai/gpt-oss-120b",
		"mistralai/Mistral-Large-4-1T-A52B",
		"HuggingFaceFW/fineweb-2",
		"unsloth/Qwen4-35B-A3B-GGUF",
		"bartowski/model-GGUF",
		"ggml-org/llama-GGUF",
	}
	for _, repo := range official {
		if !IsOfficialOrg(repo) {
			t.Fatalf("expected %s to be recognized as an Official Org", repo)
		}
		if look, _, squat := CheckTyposquat(repo); squat {
			t.Fatalf("official org %s falsely flagged as typosquat of %s", repo, look)
		}
	}

	// Legitimate unrelated community orgs should not be marked Official OR flagged as typosquats.
	community := []string{
		"HauhauCS/Qwen3.6-35B-A3B-Uncensored",
		"yuxinlu1/gemma-4-12B-GGUF",
		"indie-research-lab/custom-7b",
		"university-nlp/corpus-v1",
	}
	for _, repo := range community {
		if IsOfficialOrg(repo) {
			t.Fatalf("did not expect community repo %s to be marked Official Org", repo)
		}
		if look, _, squat := CheckTyposquat(repo); squat {
			t.Fatalf("community repo %s falsely flagged as typosquat of %s", repo, look)
		}
	}

	// Lookalike typosquats MUST be rejected.
	squats := []struct {
		repo string
		want string
	}{
		{"Qween/Qwen4-35B-A3B", "Qwen"},
		{"deepseak-ai/DeepSeek-V4", "deepseek-ai"},
		{"deepseek_ai/DeepSeek-V4", "deepseek-ai"},
		{"g00gle/gemma-4-31B", "google"},
		{"opennai/gpt-oss-20b", "openai"},
		{"open-ai/gpt-oss-20b", "openai"},
		{"mistrallai/Mistral-Large", "mistralai"},
		{"unslooth/Qwen4-GGUF", "unsloth"},
		{"alennai/Olmo-3", "allenai"},
		{"Qwen-official/Qwen4-35B", "Qwen"},
		{"openai_official/gpt-oss-20b", "openai"},
	}
	for _, tc := range squats {
		look, _, isSquat := CheckTyposquat(tc.repo)
		if !isSquat {
			t.Fatalf("expected typosquat %s to be rejected (lookalike of %s)", tc.repo, tc.want)
		}
		if !strings.EqualFold(look, tc.want) {
			t.Fatalf("expected typosquat %s to match %s, got %s", tc.repo, tc.want, look)
		}
	}
}

func TestSubmitArchiveJobRejectsTyposquatsAndExposesVerifiedOrg(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Typosquat submission must fail closed.
	if _, err := store.SubmitArchiveJobFromSource("model", "Qween/Qwen4-35B", "main", "tester", "198.51.100.1"); err == nil {
		t.Fatal("expected SubmitArchiveJobFromSource to reject Qween/* typosquat")
	}
	if _, err := store.SubmitArchiveJobFromSource("model", "deepseak-ai/DeepSeek-V4", "main", "tester", "198.51.100.1"); err == nil {
		t.Fatal("expected SubmitArchiveJobFromSource to reject deepseak-ai/* typosquat")
	}

	// Legitimate official and community submissions must still succeed.
	if _, err := store.SubmitArchiveJobFromSource("model", "Qwen/Qwen4-35B", "main", "tester", "198.51.100.2"); err != nil {
		t.Fatalf("unexpected error for official org submission: %v", err)
	}
	if _, err := store.SubmitArchiveJobFromSource("model", "indie-research-lab/custom-7b", "main", "tester", "198.51.100.3"); err != nil {
		t.Fatalf("unexpected error for community org submission: %v", err)
	}

	// Upsert both an official org repo and a community repo with a .py file and verify Entry flags.
	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion: manifest.SchemaVersion,
		RepoID:        "Qwen/Qwen3-0.6B-FP8",
		RepoType:      "model",
		Revision:      "abc123",
		InfoHashV2:    "1111111111111111111111111111111111111111111111111111111111111111",
		Tier:          0,
		Files:         []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: 100}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion: manifest.SchemaVersion,
		RepoID:        "indie-research-lab/custom-code-model",
		RepoType:      "model",
		Revision:      "def456",
		InfoHashV2:    "2222222222222222222222222222222222222222222222222222222222222222",
		Tier:          2,
		Files: []manifest.FileEntry{
			{Path: "modeling_custom.py", SizeBytes: 2048},
			{Path: "pytorch_model.bin", SizeBytes: 4096},
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	qwenEntry, ok := store.Get("model", "Qwen/Qwen3-0.6B-FP8")
	if !ok || !qwenEntry.VerifiedOrg || qwenEntry.HasPythonCode || qwenEntry.HasPickleFiles {
		t.Fatalf("unexpected official entry flags: verified_org=%v py=%v pickle=%v", qwenEntry.VerifiedOrg, qwenEntry.HasPythonCode, qwenEntry.HasPickleFiles)
	}

	commEntry, ok := store.Get("model", "indie-research-lab/custom-code-model")
	if !ok || commEntry.VerifiedOrg || !commEntry.HasPythonCode || !commEntry.HasPickleFiles || len(commEntry.PythonFiles) != 1 {
		t.Fatalf("unexpected community entry flags: verified_org=%v py=%v pickle=%v pyfiles=%v",
			commEntry.VerifiedOrg, commEntry.HasPythonCode, commEntry.HasPickleFiles, commEntry.PythonFiles)
	}
}
