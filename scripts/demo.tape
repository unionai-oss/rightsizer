# The README / docs demo. Regenerate from the repo root with:
#   cargo build --release -p rightsizer-cli
#   PATH="$PWD/target/release:$PATH" vhs scripts/demo.tape
# Needs vhs (https://github.com/charmbracelet/vhs) and an `rsz` with the
# managed-ML adapters (built from main, or a release after 0.1.0) on PATH.

Output docs/assets/demo.gif

Require rsz

Set Shell "bash"
Set FontSize 16
Set Width 1240
Set Height 660
Set Padding 26
Set Theme "Catppuccin Mocha"
Set TypingSpeed 32ms
Set WindowBar Colorful

# A throwaway working directory with a config, a Kubernetes Job, a Slurm
# script and a Vertex AI CustomJob. rsz colors its output on a terminal.
Hide
Type `export PS1='\[\e[1;38;5;141m\]❯\[\e[0m\] ' D=$(mktemp -d) CLICOLOR_FORCE=1 K=k8s://dev/ml/job/train/main && cd $D && clear`
Enter
Type `printf '[history]\nuri = \"sqlite://./history.db\"\n\n[k8s]\ncluster = \"dev\"\n\n[slurm]\ncluster = \"hpc\"\ngres = { \"A100-80G\" = \"a100\" }\n\n[vertex]\nproject = \"acme-ml\"\nlocation = \"us-central1\"\n' > rightsizer.toml`
Enter
Type `printf 'apiVersion: batch/v1\nkind: Job\nmetadata: {name: train, namespace: ml}\nspec:\n  template:\n    spec:\n      restartPolicy: Never\n      containers:\n        - name: main\n          image: ghcr.io/acme/train:1.0\n          resources:\n            requests: {cpu: \"4\", memory: 16Gi}\n            limits: {memory: 32Gi}\n' > train.yaml`
Enter
Type `printf '#!/bin/bash\n#SBATCH --job-name=finetune\n#SBATCH --mem=64G\n#SBATCH --cpus-per-task=8\n#SBATCH --gres=gpu:a100:1\npython finetune.py\n' > finetune.sbatch`
Enter
Type `printf 'displayName: embed\njobSpec:\n  workerPoolSpecs:\n    - machineSpec: {machineType: n1-highmem-16}\n      replicaCount: 1\n      containerSpec: {imageUri: gcr.io/acme/embed:1.0}\n' > embed.yaml`
Enter
# The Vertex AI job has run before (peaks of about 20Gi).
Type `for p in 20Gi 22Gi 21Gi 19Gi 23Gi; do rsz outcome gcp://acme-ml/default/custom-job/embed --status succeeded --memory-peak $p --duration 20m; done > /dev/null`
Enter
Type "clear"
Enter
Show

# Kubernetes: the prior, five runs, then the recommendation.
Type "# A Kubernetes Job that asks for 16Gi and 4 CPUs"
Sleep 400ms
Enter
Type "grep -A2 resources train.yaml"
Sleep 300ms
Enter
Sleep 1.2s

Type "rsz recommend -p k8s train.yaml"
Sleep 300ms
Enter
Sleep 2.2s

Type "# It ran five times and peaked at about 5-6Gi"
Sleep 400ms
Enter
Type "for p in 5Gi 5.5Gi 6Gi 5.2Gi 5.8Gi; do rsz outcome $K --status succeeded --memory-peak $p --duration 20m; done"
Sleep 300ms
Enter
Sleep 1.8s

Type "clear"
Enter
Type "rsz recommend -p k8s train.yaml"
Sleep 300ms
Enter
Sleep 3s
Type "# Smaller requests recommended, held at the prior until trusted measurements exist"
Sleep 3.5s
Enter

# Slurm: same engine, native #SBATCH directives (GPU included).
Type "clear"
Enter
Type "# Same engine for Slurm scripts"
Sleep 400ms
Enter
Type "grep SBATCH finetune.sbatch"
Sleep 300ms
Enter
Sleep 1.2s
Type "rsz recommend -p slurm finetune.sbatch"
Sleep 300ms
Enter
Sleep 2.5s

# Vertex AI: machine-type catalogs (Azure ML and Databricks work the same way).
Type "# ...and Vertex AI, Azure ML and Databricks jobs (this one has history)"
Sleep 400ms
Enter
Type "rsz recommend -p vertex embed.yaml"
Sleep 300ms
Enter
Sleep 3.5s
Type "# Flyte and Ray via the Python SDK; anything else via plugins"
Sleep 4s
