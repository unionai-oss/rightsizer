"""Flyte tenants: OSS Flyte's in-pod org ``local`` and the API's empty org are one org."""

from rightsizer_runtime.flyte_child import flyte_key, flyte_tenant


def test_local_and_empty_orgs_are_one_org():
    assert flyte_tenant("local", "flytesnacks", "development") == "default/flytesnacks/development"
    assert flyte_tenant("", "flytesnacks", "development") == "default/flytesnacks/development"
    assert flyte_tenant(None, "flytesnacks", "development") == "default/flytesnacks/development"
    assert flyte_key("local", "p", "d", "env.t") == flyte_key("", "p", "d", "env.t") == "flyte://default/p/d/env.t"


def test_other_orgs_are_kept():
    assert flyte_tenant("acme", "p", "d") == "acme/p/d"
    assert flyte_tenant(" local ", "p", "d") == "default/p/d"
