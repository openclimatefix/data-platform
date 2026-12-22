/*- Queries for the geometries table ------------------------------ */

-- name: CreateGeometry :one
INSERT INTO loc.geometries AS l (
    geometry_name, geom, geometry_type_id, associated_point, country_code
) VALUES (
    LOWER(sqlc.arg(geometry_name)::TEXT),
    ST_GEOMFROMTEXT(sqlc.arg(geom)::TEXT, 4326),
    $1,
    COALESCE(
        ST_GEOMFROMTEXT(sqlc.narg(associated_point)::TEXT, 4326),
        ST_CENTROID(ST_GEOMFROMTEXT(sqlc.arg(geom)::TEXT, 4326))
    ),
    sqlc.narg(country_code)::CHAR(2)
) RETURNING
    l.geometry_uuid,
    l.geometry_name,
    ST_X(l.associated_point)::REAL AS longitude,
    ST_Y(l.associated_point)::REAL AS latitude;

-- name: RenameGeometry :one
UPDATE loc.geometries AS l
SET geometry_name = LOWER(sqlc.arg(new_geometry_name)::TEXT)
WHERE l.geometry_uuid = $1
RETURNING
    l.geometry_uuid,
    l.geometry_name,
    ST_X(l.associated_point)::REAL AS longitude,
    ST_Y(l.associated_point)::REAL AS latitude;

-- name: ReownGeometry :one
/* ReownGeometry assigns a new owning_entity_id to a geometry.
 * To keep maintenance down to a minimum, it creates any missing entities on the fly.
* If the input external_id is an empty string, the owning_entity_id is set to NULL.
 */
WITH input AS (
    SELECT NULLIF(sqlc.arg(new_owning_entity_external_id)::TEXT, '') AS ext_id
),
target_entity AS (
    INSERT INTO loc.entities (external_id)
    SELECT ext_id FROM input
    WHERE ext_id IS NOT NULL
    ON CONFLICT (external_id) DO NOTHING
    RETURNING entity_id
),
selected_entity AS (
    SELECT entity_id FROM target_entity
    UNION ALL
    SELECT e.entity_id
    FROM loc.entities AS e
        INNER JOIN input AS i ON e.external_id = i.ext_id
    LIMIT 1
)
UPDATE loc.geometries AS l
SET owning_entity_id = (SELECT entity_id FROM selected_entity)
WHERE l.geometry_uuid = $1
RETURNING
    l.geometry_uuid,
    l.owning_entity_id;

-- name: GetGeometryWKB :one
/* GetGeometryWKB returns the geometries in WKB format for the given geometry UUIDs. */
SELECT
    geometry_uuid,
    ST_ASBINARY(geom)::BYTEA AS geom_wkb
FROM loc.geometries
WHERE geometry_uuid = ANY(sqlc.arg(geometry_uuids)::UUID[]);

-- name: GetGeometryGeoJSON :one
/* GetLocationGeoJSON returns a GeoJSON FeatureCollection for the given geometries.
 * The simplification level can be adjusted via the `simplification_level` argument.
 */
SELECT
    JSON_BUILD_OBJECT(
        'type', 'FeatureCollection',
        'features', JSON_AGG(
            ST_ASGEOJSON(
                sl.*, id_column => 'geometry_uuid'::TEXT, geom_column => 'geom_simple'
            )::JSONB
        )
    ) AS geojson
FROM (
    SELECT
        l.geometry_uuid,
        l.geometry_name,
        l.geometry_type_id,
        ST_SIMPLIFYPRESERVETOPOLOGY(l.geom, sqlc.arg(simplification_level)::REAL) AS geom_simple
    FROM loc.geometries AS l
    WHERE l.geometry_uuid = ANY(sqlc.arg(geometry_uuids)::UUID[])
) AS sl;

/*- Queries for geometry components --------------------------------- */

-- name: CheckGeometryExists :one
SELECT EXISTS(
    SELECT 1
    FROM loc.geometries AS g
    WHERE g.geometry_uuid = sqlc.arg(geometry_uuid)::UUID
);

-- name: DeleteGeometryComponents :exec
DELETE FROM loc.geometry_components AS gc
WHERE gc.geometry_uuid = sqlc.arg(geometry_uuid)::UUID;

-- name: InsertGeometryComponents :exec
INSERT INTO loc.geometry_components (
    geometry_uuid,
    source_geometry_uuid,
    weight
)
SELECT
    sqlc.arg(geometry_uuid)::UUID AS geometry_uuid,
    UNNEST(sqlc.arg(source_geometry_uuids)::UUID[]) AS source_geometry_uuid,
    UNNEST(sqlc.arg(weights)::DOUBLE PRECISION[]) AS weight;

-- name: DeleteGeometry :execrows
DELETE FROM loc.geometries AS g
WHERE g.geometry_uuid = sqlc.arg(geometry_uuid)::UUID;

/*- Queries for the sources table -------------------------------------*/

-- name: GetSourceAtTimestamp :one
/* GetSourceAtTimestamp returns the source for a given geometry and source type at a
 * specific timestamp.
 */
SELECT
    s.capacity_watts,
    s.capacity_limit_sip,
    s.source_type_id,
    s.geometry_uuid,
    s.geometry_name,
    s.country_code,
    s.sys_period,
    s.longitude,
    s.latitude,
    s.owning_entity_id,
    s.metadata_jsonb,
    s.is_composite,
    s.source_geometry_uuids,
    s.source_weights
FROM loc.sources_mv AS s
WHERE
    s.geometry_uuid = $1
    AND s.source_type_id = $2
    AND s.sys_period @> sqlc.arg(at_timestamp_utc)::TIMESTAMP;

-- name: GetSourceAtTimestampElseEarliest :one
/* GetSourceAtTimestampElseEarliest returns the source for a given geometry and source type at a
 * specific timestamp, falling back to the geometry's earliest known state when the timestamp
 * predates it.
 *
 * This exists for read RPCs that use the source only to identify the location (name, uuid,
 * source type) before querying time-ranged data. Pinning that lookup to the start of a requested
 * window makes the whole RPC fail with NOT_FOUND whenever the window opens before the location
 * was created, even if data exists later in the window. Here, no rows are returned only when the
 * geometry has genuinely never had an entry for this source type.
 */
SELECT
    s.geometry_uuid,
    s.geometry_name,
    s.source_type_id
FROM loc.sources_mv AS s
WHERE
    s.geometry_uuid = $1
    AND s.source_type_id = $2
ORDER BY
    (s.sys_period @> sqlc.arg(at_timestamp_utc)::TIMESTAMP) DESC,
    LOWER(s.sys_period) ASC
LIMIT 1;

-- name: CheckSourceExists :one
/* CheckSourceExists returns true if the given geometry and source type has ever had an entry. */
SELECT EXISTS(
    SELECT 1
    FROM loc.sources_history
    WHERE geometry_uuid = $1
        AND source_type_id = $2
);

-- name: CreateSourceEntry :one
/* CreateSourceEntry creates a new source entry for a given geometry and source type.
 * It fetches the state prior to the input valid time, and only inserts the new row if it differs
 * from the previous one.
 */
WITH prev_state AS (
    SELECT
        sh.capacity_watts,
        sh.capacity_limit_sip,
        sh.metadata
    FROM loc.sources_history AS sh
    WHERE sh.geometry_uuid = $1
        AND sh.source_type_id = $2
        AND sh.valid_from_utc <= $3
    ORDER BY sh.valid_from_utc DESC
    LIMIT 1
),
new_state AS (
    SELECT
        $1::UUID AS geometry_uuid,
        $2::SMALLINT AS source_type_id,
        $3::TIMESTAMP AS valid_from_utc,
        sqlc.arg(capacity_watts)::BIGINT AS capacity_watts,
        sqlc.narg(capacity_limit_sip)::SMALLINT AS capacity_limit_sip,
        CASE WHEN sqlc.arg(metadata)::JSONB = '{}'::JSONB THEN NULL ELSE sqlc.arg(metadata)::JSONB END AS metadata
)
INSERT INTO loc.sources_history (
    geometry_uuid,
    source_type_id,
    capacity_watts,
    capacity_limit_sip,
    valid_from_utc,
    metadata
)
SELECT
    n.geometry_uuid,
    n.source_type_id,
    n.capacity_watts,
    n.capacity_limit_sip,
    n.valid_from_utc,
    n.metadata
FROM new_state AS n
    LEFT OUTER JOIN prev_state AS p ON TRUE
WHERE p.capacity_watts IS DISTINCT FROM n.capacity_watts
    OR p.capacity_limit_sip IS DISTINCT FROM n.capacity_limit_sip
    OR p.metadata IS DISTINCT FROM n.metadata
RETURNING geometry_uuid, source_type_id, capacity_watts, valid_from_utc, metadata;

-- name: BatchCreateSourceEntries :many
/* BatchCreateSourceEntries creates new source history entries for many geometries of a single
 * source type at once. Like CreateSourceEntry, it only inserts rows whose capacity or metadata
 * differ from the geometry's previous state, but does so set-based instead of one row at a time.
 * Where set_capacity (or set_metadata) is false for a geometry, the corresponding capacity_watts
 * (or metadata) value is ignored and the previous state's value is kept. An empty metadata object
 * clears the metadata.
 * Callers are responsible for refreshing loc.sources_mv afterwards - this is intentionally not
 * done here so that many geometries can be updated with a single refresh.
 */
WITH input AS (
    SELECT
        u.geometry_uuid,
        sc.set_capacity,
        c.capacity_watts,
        sm.set_metadata,
        m.metadata
    FROM UNNEST(sqlc.arg(geometry_uuids)::UUID[]) WITH ORDINALITY AS u (geometry_uuid, ord)
        INNER JOIN UNNEST(sqlc.arg(set_capacity)::BOOLEAN[]) WITH ORDINALITY AS sc (set_capacity, ord)
        ON u.ord = sc.ord
        INNER JOIN UNNEST(sqlc.arg(capacity_watts)::BIGINT[]) WITH ORDINALITY AS c (capacity_watts, ord)
        ON u.ord = c.ord
        INNER JOIN UNNEST(sqlc.arg(set_metadata)::BOOLEAN[]) WITH ORDINALITY AS sm (set_metadata, ord)
        ON u.ord = sm.ord
        INNER JOIN UNNEST(sqlc.arg(metadata)::JSONB[]) WITH ORDINALITY AS m (metadata, ord)
        ON u.ord = m.ord
),
prev_state AS (
    SELECT DISTINCT ON (sh.geometry_uuid)
        sh.geometry_uuid,
        sh.capacity_watts,
        sh.capacity_limit_sip,
        sh.metadata
    FROM loc.sources_history AS sh
        INNER JOIN input USING (geometry_uuid)
    WHERE sh.source_type_id = sqlc.arg(source_type_id)::SMALLINT
        AND sh.valid_from_utc <= sqlc.arg(valid_from_utc)::TIMESTAMP
    ORDER BY sh.geometry_uuid ASC, sh.valid_from_utc DESC
),
new_state AS (
    SELECT
        i.geometry_uuid,
        p.capacity_watts AS prev_capacity_watts,
        p.metadata AS prev_metadata,
        p.capacity_limit_sip,
        CASE WHEN i.set_capacity THEN i.capacity_watts ELSE p.capacity_watts END AS capacity_watts,
        CASE
            WHEN NOT i.set_metadata THEN p.metadata
            WHEN i.metadata = '{}'::JSONB THEN NULL
            ELSE i.metadata
        END AS metadata
    FROM input AS i
        LEFT OUTER JOIN prev_state AS p USING (geometry_uuid)
)
INSERT INTO loc.sources_history (
    geometry_uuid, source_type_id, capacity_watts, capacity_limit_sip, valid_from_utc, metadata
)
SELECT
    n.geometry_uuid,
    sqlc.arg(source_type_id)::SMALLINT,
    n.capacity_watts,
    n.capacity_limit_sip,
    sqlc.arg(valid_from_utc)::TIMESTAMP,
    n.metadata
FROM new_state AS n
WHERE n.prev_capacity_watts IS DISTINCT FROM n.capacity_watts
    OR n.prev_metadata IS DISTINCT FROM n.metadata
RETURNING geometry_uuid, capacity_watts;

-- name: RefreshSourcesMaterializedView :exec
REFRESH MATERIALIZED VIEW CONCURRENTLY loc.sources_mv;

-- name: DecommissionSource :exec
/* DecommissionSource creates a new source entry for a given geometry and source type with 0 capacity.
 */
INSERT INTO loc.sources_history (
    geometry_uuid,
    source_type_id,
    capacity_watts,
    capacity_limit_sip,
    valid_from_utc,
    metadata
) VALUES (
    $1,
    $2,
    0,
    NULL,
    DATE_TRUNC('minute', CURRENT_TIMESTAMP),
    NULL
);

-- name: GetSourceHistory :many
/* GetSourceHistory shows all the historical records for a given geometry and source type. */
SELECT
    s.capacity_watts,
    s.capacity_limit_sip,
    s.metadata,
    LOWER(s.sys_period)::TIMESTAMP AS valid_from_utc
FROM loc.sources_mv AS s
WHERE s.geometry_uuid = $1
    AND s.source_type_id = $2
    AND LOWER(s.sys_period) >= sqlc.arg(start_timestamp_utc)::TIMESTAMP
    AND LOWER(s.sys_period) < sqlc.arg(end_timestamp_utc)::TIMESTAMP
ORDER BY valid_from_utc ASC;

-- name: ListSourcesAtTimestamp :many
/* ListSourcesAtTimestamp returns all sources that match the given filters.
 */
WITH unfiltered_sources AS (
    SELECT
        ls.source_type_id,
        ls.geometry_uuid,
        ls.capacity_watts,
        ls.capacity_limit_sip,
        ls.geometry_name,
        ls.geometry_type_id,
        ls.country_code,
        ls.owning_entity_id,
        ls.longitude,
        ls.latitude,
        ls.metadata_jsonb,
        ls.is_composite
    FROM loc.sources_mv AS ls
    WHERE ls.sys_period @> sqlc.arg(at_timestamp_utc)::TIMESTAMP
)
SELECT *
FROM unfiltered_sources AS us
WHERE
    (
        sqlc.narg(source_type_id)::SMALLINT IS NULL
        OR us.source_type_id = sqlc.narg(source_type_id)::SMALLINT
    )
    AND (
        ARRAY_LENGTH(sqlc.arg(geometry_uuids)::UUID[], 1) IS NULL
        OR us.geometry_uuid = ANY(sqlc.arg(geometry_uuids)::UUID[])
    )
    AND (
        ARRAY_LENGTH(sqlc.arg(geometry_names)::TEXT[], 1) IS NULL
        OR us.geometry_name = ANY(sqlc.arg(geometry_names)::TEXT[])
    )
    AND (
        sqlc.narg(geometry_type_id)::SMALLINT IS NULL
        OR us.geometry_type_id = sqlc.narg(geometry_type_id)::SMALLINT
    )
    AND (
        sqlc.narg(country_code)::TEXT IS NULL
        OR us.country_code = sqlc.narg(country_code)::TEXT
    )
    AND (
        sqlc.narg(owning_entity_external_id)::TEXT IS NULL
        OR us.owning_entity_id = (
            SELECT entity_id
            FROM loc.entities
            WHERE external_id = sqlc.narg(owning_entity_external_id)::TEXT
        )
    );

-- name: ListSourcesAtTimestampWithin :many
/* ListSourcesAtTimestampWithin returns all sources that match the given filters
 * and are within a given geometry.
 */
WITH target_outer AS (
    SELECT geom
    FROM loc.geometries
    WHERE geometry_uuid = sqlc.arg(outer_geometry_uuid)::UUID
),
unfiltered_sources AS (
    SELECT
        ls.source_type_id,
        ls.geometry_uuid,
        ls.capacity_watts,
        ls.capacity_limit_sip,
        ls.geometry_name,
        ls.geometry_type_id,
        ls.country_code,
        ls.longitude,
        ls.latitude,
        ls.owning_entity_id,
        ls.metadata_jsonb,
        ls.is_composite
    FROM loc.sources_mv AS ls
        INNER JOIN loc.geometries AS l USING (geometry_uuid)
    WHERE ls.sys_period @> sqlc.arg(at_timestamp_utc)::TIMESTAMP
        AND ls.geometry_uuid <> sqlc.arg(outer_geometry_uuid)::UUID
        AND ST_WITHIN(l.geom, (SELECT geom FROM target_outer))
)
SELECT *
FROM unfiltered_sources AS us
WHERE
    (
        sqlc.narg(source_type_id)::SMALLINT IS NULL
        OR us.source_type_id = sqlc.narg(source_type_id)::SMALLINT
    )
    AND (
        ARRAY_LENGTH(sqlc.arg(geometry_uuids)::UUID[], 1) IS NULL
        OR us.geometry_uuid = ANY(sqlc.arg(geometry_uuids)::UUID[])
    )
    AND (
        ARRAY_LENGTH(sqlc.arg(geometry_names)::TEXT[], 1) IS NULL
        OR us.geometry_name = ANY(sqlc.arg(geometry_names)::TEXT[])
    )
    AND (
        sqlc.narg(geometry_type_id)::SMALLINT IS NULL
        OR us.geometry_type_id = sqlc.narg(geometry_type_id)::SMALLINT
    )
    AND (
        sqlc.narg(country_code)::TEXT IS NULL
        OR us.country_code = sqlc.narg(country_code)::TEXT
    )
    AND (
        sqlc.narg(owning_entity_external_id)::TEXT IS NULL
        OR us.owning_entity_id = (
            SELECT entity_id
            FROM loc.entities
            WHERE external_id = sqlc.narg(owning_entity_external_id)::TEXT
        )
    );

-- name: ListSourcesAtTimestampWithout :many
/* ListSourcesAtTimestampWithout returns all sources that match the given filters
 * and contain a given geometry's associated point.
 */
WITH target_inner AS (
    SELECT associated_point
    FROM loc.geometries
    WHERE geometry_uuid = sqlc.arg(inner_geometry_uuid)::UUID
),
unfiltered_sources AS (
    SELECT
        ls.source_type_id,
        ls.geometry_uuid,
        ls.capacity_watts,
        ls.capacity_limit_sip,
        ls.geometry_name,
        ls.geometry_type_id,
        ls.country_code,
        ls.longitude,
        ls.latitude,
        ls.owning_entity_id,
        ls.metadata_jsonb,
        ls.is_composite
    FROM loc.sources_mv AS ls
        INNER JOIN loc.geometries AS l USING (geometry_uuid)
    WHERE ls.sys_period @> sqlc.arg(at_timestamp_utc)::TIMESTAMP
        AND ls.geometry_uuid <> sqlc.arg(inner_geometry_uuid)::UUID
        AND ST_CONTAINS(l.geom, (SELECT associated_point FROM target_inner))
)
SELECT *
FROM unfiltered_sources AS us
WHERE
    (
        sqlc.narg(source_type_id)::SMALLINT IS NULL
        OR us.source_type_id = sqlc.narg(source_type_id)::SMALLINT
    )
    AND (
        ARRAY_LENGTH(sqlc.arg(geometry_uuids)::UUID[], 1) IS NULL
        OR us.geometry_uuid = ANY(sqlc.arg(geometry_uuids)::UUID[])
    )
    AND (
        sqlc.narg(geometry_type_id)::SMALLINT IS NULL
        OR us.geometry_type_id = sqlc.narg(geometry_type_id)::SMALLINT
    )
    AND (
        sqlc.narg(country_code)::TEXT IS NULL
        OR us.country_code = sqlc.narg(country_code)::TEXT
    )
    AND (
        sqlc.narg(owning_entity_external_id)::TEXT IS NULL
        OR us.owning_entity_id = (
            SELECT entity_id
            FROM loc.entities
            WHERE external_id = sqlc.narg(owning_entity_external_id)::TEXT
        )
    );
