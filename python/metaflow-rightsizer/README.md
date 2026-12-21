# metaflow-rightsizer

Metaflow namespace extension (`metaflow_extensions.rightsizer`) registering the
`@rightsize` step decorator for [rightsizer](https://unionai-oss.github.io/rightsizer/).

```bash
pip install metaflow-rightsizer
```

Use directly on steps or enable across a flow via:

```bash
METAFLOW_DEFAULT_DECOSPECS=rightsize python my_flow.py run
```
