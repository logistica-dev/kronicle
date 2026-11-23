# tests/integration/core/test_zone_hierarchy.py
"""Exercises the core zone hierarchy routes through the SDK."""

import pytest
from kronicle_sdk.connectors.abc_connector import KronicleHTTPError
from kronicle_sdk.models.rbac.kronicle_zone import KronicleZone
from kronicle_sdk.utils.str_utils import tiny_id


def _zone(kronicle_core, role: str) -> KronicleZone:
    return kronicle_core.create_zone(KronicleZone(name=f"hier_{role}_{tiny_id()}", details={"test": True}))


def _cleanup_zones(kronicle_core, *zones: KronicleZone) -> None:
    """Detach hierarchy links then delete zones, ignoring already-removed ones."""
    for zone in zones:
        try:
            if parent := kronicle_core.get_zone_parent(zone_id=zone.id):
                kronicle_core.detach_zone(parent_id=parent.id, child_id=zone.id)
        except Exception:
            pass
    for zone in zones:
        try:
            kronicle_core.delete_zone(zone_id=zone.id)
        except Exception:
            pass


@pytest.mark.integration
def test_api_attach_and_detach_zone(kronicle_core):
    """POST/DELETE /core/v1/zones/{child_id}/parent, plus direct parent/child listings."""
    parent = _zone(kronicle_core, "parent")
    child = _zone(kronicle_core, "child")
    try:
        assert kronicle_core.attach_zone(parent_id=parent.id, child_id=child.id)

        parents = kronicle_core.list_zone_parents(zone_id=child.id)
        assert [str(p.id) for p in parents] == [str(parent.id)]

        children = kronicle_core.list_zone_children(zone_id=parent.id)
        assert any(str(c.id) == str(child.id) for c in children)

        assert kronicle_core.detach_zone(parent_id=parent.id, child_id=child.id)
        assert kronicle_core.list_zone_parents(zone_id=child.id) == []
        assert all(str(c.id) != str(child.id) for c in kronicle_core.list_zone_children(zone_id=parent.id))
    finally:
        _cleanup_zones(kronicle_core, child, parent)


@pytest.mark.integration
def test_api_zone_ancestors_and_descendants(kronicle_core):
    """GET /core/v1/zones/{zone_id}/ancestors and /descendants are transitive."""
    root = _zone(kronicle_core, "root")
    middle = _zone(kronicle_core, "middle")
    leaf = _zone(kronicle_core, "leaf")
    try:
        kronicle_core.attach_zone(parent_id=root.id, child_id=middle.id)
        kronicle_core.attach_zone(parent_id=middle.id, child_id=leaf.id)

        ancestors = {str(a.id) for a in kronicle_core.list_zone_ancestors(zone_id=leaf.id)}
        assert {str(root.id), str(middle.id)} <= ancestors

        descendants = {str(d.id) for d in kronicle_core.list_zone_descendants(zone_id=root.id)}
        assert {str(middle.id), str(leaf.id)} <= descendants

        direct_parent = kronicle_core.get_zone_parent(zone_id=leaf.id)
        assert direct_parent is not None
        assert str(direct_parent.id) == str(middle.id)
    finally:
        _cleanup_zones(kronicle_core, leaf, middle, root)


@pytest.mark.integration
def test_api_attach_zone_rejects_self_and_cycle(kronicle_core):
    """The server rejects self-attachment and cycles with HTTP 400."""
    a = _zone(kronicle_core, "a")
    b = _zone(kronicle_core, "b")
    try:
        with pytest.raises(KronicleHTTPError) as self_exc:
            kronicle_core.attach_zone(parent_id=a.id, child_id=a.id)
        assert self_exc.value.status == 400

        kronicle_core.attach_zone(parent_id=a.id, child_id=b.id)
        with pytest.raises(KronicleHTTPError) as cycle_exc:
            kronicle_core.attach_zone(parent_id=b.id, child_id=a.id)
        assert cycle_exc.value.status == 400
    finally:
        _cleanup_zones(kronicle_core, b, a)


@pytest.mark.integration
def test_api_attach_zone_rejects_second_parent(kronicle_core):
    """A zone already attached to one parent cannot be attached to another."""
    first = _zone(kronicle_core, "first")
    second = _zone(kronicle_core, "second")
    child = _zone(kronicle_core, "child")
    try:
        kronicle_core.attach_zone(parent_id=first.id, child_id=child.id)
        with pytest.raises(KronicleHTTPError) as exc:
            kronicle_core.attach_zone(parent_id=second.id, child_id=child.id)
        assert exc.value.status == 400

        # move_zone_to_parent detaches first, then attaches to the new parent
        kronicle_core.move_zone_to_parent(parent_id=second.id, child_id=child.id)
        assert [str(p.id) for p in kronicle_core.list_zone_parents(zone_id=child.id)] == [str(second.id)]
    finally:
        _cleanup_zones(kronicle_core, child, second, first)
