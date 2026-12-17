# The README / docs demo. Regenerate from the repo root with:
#   vhs scripts/demo.tape
# Needs vhs (https://github.com/charmbracelet/vhs) and a released `rsz` on PATH
# (brew install unionai-oss/tap/rightsizer).

Output docs/assets/demo.gif

Require rsz

Set Shell "bash"
Set FontSize 15
Set Width 1180
Set Height 480
Set Padding 24
Set Theme "Catppuccin Mocha"
Set TypingSpeed 35ms
Set WindowBar Colorful

# A throwaway working directory with a config and a Kubernetes Job.
Hide
Type "export PS1='$ ' D=$(mktemp -d) && cd $D && clear"
Enter
Type `printf '[history]\nuri = \"sqlite://./history.db\"\n\n[k8s]\ncluster = \"dev\"\n' > rightsizer.toml`
Enter
Type `printf 'apiVersion: batch/v1\nkind: Job\nmetadata: {name: train, namespace: ml}\nspec:\n  template:\n    spec:\n      restartPolicy: Never\n      containers:\n        - name: main\n          image: ghcr.io/acme/train:1.0\n          resources:\n            requests: {cpu: \"4\", memory: 16Gi}\n            limits: {memory: 32Gi}\n' > train.yaml`
Enter
Type "clear"
Enter
Show

Type "# A Kubernetes Job that asks for 16Gi and 4 CPUs"
Sleep 400ms
Enter
Type "grep -A2 resources train.yaml"
Sleep 300ms
Enter
Sleep 1.5s

Type "rsz recommend -p k8s train.yaml"
Sleep 300ms
Enter
Sleep 2.5s

Type "# The job ran five times and peaked at about 5-6Gi"
Sleep 400ms
Enter
Type "for p in 5Gi 5.5Gi 6Gi 5.2Gi 5.8Gi; do rsz outcome k8s://dev/ml/job/train/main --status succeeded --memory-peak $p --duration 20m; done"
Sleep 300ms
Enter
Sleep 2s

Type "clear"
Enter
Type "rsz recommend -p k8s train.yaml"
Sleep 300ms
Enter
Sleep 3s

Type "# Smaller requests recommended; held at the prior until trusted measurements exist"
Sleep 4s
