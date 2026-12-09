# kronicle/api/shared_read_routes.py
from __future__ import annotations

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query

from kronicle.auth.auth_middleware import require_any_permission, require_auth, require_permission
from kronicle.deps.channel_deps import channel_service
from kronicle.deps.rbac_deps import core_service
from kronicle.schemas.filters.row_query_filter import RowQueryFilter
from kronicle.schemas.filters.row_request_filter import RowRequestFilter
from kronicle.schemas.payload.response_payload import ResponsePayload
from kronicle.schemas.permissions.permission import PermStr
from kronicle.services.channel_service import ChannelService
from kronicle.services.core_service import CoreService
from kronicle.utils.dev_logs import log_d

"""
Routes available to users with read-only permissions.
These endpoints allow safe retrieval of channel metadata and stored data.
"""
shared_read_router = APIRouter(dependencies=[Depends(require_auth)])


def _stamp_zone_id(payload: ResponsePayload, core: CoreService) -> ResponsePayload:
    """Stamp a single metadata payload with the zone_id matching its core schema record."""
    core_channel = core.get_core_channel(payload.id)
    if core_channel:
        payload.zone_id = core_channel.zone.id if core_channel.zone else None
    return payload


# def parse_from_date(
#     from_date: str = Query(None, description="Optional date string, return rows from this date")  # noqa: B008
# ) -> IsoDateTime | None:
#     try:
#         return None if from_date is None else IsoDateTime.normalize_value(from_date)
#     except ValueError as e:
#         raise BadRequestError(f"Incorrect query parameter: {e}", details={"from_date": from_date}) from e


# def parse_to_date(
#     to_date: str = Query(None, description="Optional date string, return rows up to this date")  # noqa: B008
# ) -> IsoDateTime | None:
#     try:
#         return None if to_date is None else IsoDateTime.normalize_value(to_date)
#     except ValueError as e:
#         raise BadRequestError(f"Incorrect query parameter: {e}", details={"to_date": to_date}) from e


@shared_read_router.get(
    "/channels",
    summary="list all available channels",
    description=("""
        Fetches metadata for all registered channels.<br>
        Each entry includes schema, metadata, tags, and the number of available rows.c
        No data rows are returned in this endpoint.<br>
        Optionally, filter by a name or tag_key/tag_value pair.
        When filtering by 'name', a single metadata payload (or None if not found) is returned.,
        """),
    response_model=list[ResponsePayload] | ResponsePayload | None,
    dependencies=[Depends(require_permission(PermStr.CHANNEL_READ))],
)
async def fetch_all_channels_metadata(
    name: str | None = Query(None, description="Optional name to filter by"),
    tags: list[str] | None = Query(  # noqa: B008
        None,
        description="Optional tags as comma-separated key:value pairs, e.g., color:red",
    ),
    metadata: list[str] | None = Query(  # noqa: B008
        None,
        description="Optional tags as comma-separated key:value pairs, e.g., color:red",
    ),
    data_service: ChannelService = Depends(channel_service),  # noqa: B008
    core: CoreService = Depends(core_service),  # noqa: B008
) -> list[ResponsePayload] | ResponsePayload | None:
    here = "fetch_all_channels_metadata"
    # Name filter takes priority
    if name:
        by_name = await data_service.fetch_metadata_by_name(name=name)
        return _stamp_zone_id(by_name, core) if by_name else None
    # Tags filter
    if tags:
        log_d(here, "tags:", tags)
        return await data_service.fetch_metadata_by_tags(tags=tags)
    if metadata:
        log_d(here, "metadata:", metadata)
        return await data_service.fetch_metadata_by_user_meta(user_meta=metadata)
    return await data_service.fetch_all_metadata()


@shared_read_router.get(
    "/channels/{channel_id}",
    summary="Fetch metadata for a specific channel",
    description=(
        "Retrieves metadata for the specified `channel_id`, including schema, tags, and metadata.\n"
        "The response also includes the number of rows stored for that channel\n"
        "but does not include the row data itself."
    ),
    response_model=ResponsePayload,
    dependencies=[Depends(require_permission(PermStr.CHANNEL_READ))],
)
async def fetch_channel(
    channel_id: UUID,
    data_service: ChannelService = Depends(channel_service),  # noqa: B008
    core: CoreService = Depends(core_service),  # noqa: B008
) -> ResponsePayload:
    channel = await data_service.fetch_metadata(channel_id)
    return _stamp_zone_id(channel, core)


@shared_read_router.get(
    path="/channels/{channel_id}/rows",
    summary="Fetch stored rows for a specific channel",
    description=(
        "Retrieves all stored time-series rows for the specified `channel_id`.\n"
        "Filtering, ordering, pagination, and column selection are supported via query parameters.\n"
        "The response includes both metadata and data rows according to the channel's schema.\n"
    ),
    response_model=ResponsePayload,
    dependencies=[Depends(require_any_permission(PermStr.CHANNEL_READ, PermStr.ROW_READ))],
)
async def fetch_channel_rows(
    channel_id: UUID,
    filter: Annotated[RowQueryFilter, Depends(RowQueryFilter.from_query_params)],
    data_service: ChannelService = Depends(channel_service),  # noqa: B008
) -> ResponsePayload:
    request_filter = RowRequestFilter.from_query(filter)
    return await data_service.fetch_rows(channel_id, filter=request_filter)


@shared_read_router.get(
    path="/channels/{channel_id}/rows/{row_id}",
    summary="Fetch a single row for a specific channel",
    description=(
        "Retrieves a single stored time-series row for the specified `channel_id` and `row_id`.\n"
        "The response includes channel metadata and the matching row.\n"
    ),
    response_model=ResponsePayload,
    dependencies=[Depends(require_any_permission(PermStr.CHANNEL_READ, PermStr.ROW_READ))],
)
async def fetch_channel_row(
    channel_id: UUID,
    row_id: int,
    data_service: ChannelService = Depends(channel_service),  # noqa: B008
) -> ResponsePayload:
    return await data_service.fetch_row(channel_id, row_id=row_id)


@shared_read_router.get(
    "/channels/{channel_id}/columns",
    summary="Fetch the data as columns for a specific channel",
    description=(
        "Retrieves all stored time-series rows for the specified `channel_id` and present them as columns.\n"
        "The response includes both metadata and data columns according to the channel's schema.\n"
    ),
    response_model=ResponsePayload,
    dependencies=[
        Depends(
            require_any_permission(
                PermStr.CHANNEL_READ,
                PermStr.ROW_READ,
            )
        )
    ],
)
async def fetch_channel_columns(
    channel_id: UUID,
    filter: Annotated[RowQueryFilter, Depends(RowQueryFilter.from_query_params)],
    data_service: ChannelService = Depends(channel_service),  # noqa: B008
) -> ResponsePayload:
    request_filter = RowRequestFilter.from_query(filter)
    return await data_service.fetch_columns(channel_id, filter=request_filter)
