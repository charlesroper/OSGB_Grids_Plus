# OSGB Grids Plus

Canonical domain language for Great Britain's British National Grid tiling system and its boundary enrichments.

## Grid & Geography

**British National Grid (BNG)**:
The Ordnance Survey planar reference grid (`EPSG:27700`) on the `OSGB36` datum covering Great Britain from 0–700 km East and 0–1,300 km North. `BNG` refers specifically to the projected grid, while `OSGB` is appropriate for the agency, the `OSGB36` datum, proper names, and discovery keywords. In UK ecology bare `BNG` also means *Biodiversity Net Gain*, so spell out **British National Grid** in full on first mention and in all standalone titles and metadata, paired with `EPSG:27700` / `OSGB36`.
_Avoid_: UK Grid, National Grid

**Grid Tile**:
A single square cell in the **British National Grid (BNG)** at one of seven standard resolutions (`100km`, `50km`, `20km`, `10km`, `5km`, `2km`, `1km`).
_Avoid_: cell, square, polygon

**Grid Reference**:
The unspaced alphanumeric identifier (`bng_ref`) that uniquely names a **Grid Tile** at its resolution, such as `TQ38` (10 km) or `TQ38A` (2 km).
_Avoid_: tile ID, square code, BNG code

**Hectad**:
A 10 km × 10 km **Grid Tile** identified by a two-letter 100 km prefix and two digits (e.g., `TQ38`). A 20 km **Grid Tile** is named after its south-west even-digit **Hectad** (e.g., `TQ28`).
_Avoid_: 10km cell, 10km block

**Quadrant**:
A 50 km × 50 km or 5 km × 5 km **Grid Tile** named by appending `NW`, `NE`, `SW`, or `SE` to its parent 100 km square or **Hectad** (e.g., `TQSW` or `TQ38SW`).
_Avoid_: 50km cell, 5km cell, quarter-tile

**DINTY Tetrad**:
A 2 km × 2 km **Grid Tile** named by appending a letter `A`–`Z` (omitting `O`) to its parent **Hectad**, ordered south-to-north and then west-to-east (e.g., `TQ38A`).
_Avoid_: 2km cell, tetrad code

**Monad**:
A 1 km × 1 km **Grid Tile** identified by a two-letter 100 km prefix and four digits, two Easting followed by two Northing (e.g., `TQ3080`).
_Avoid_: 1km cell, 1km square

**Great Britain 12NM Extent**:
England, Wales, and Scotland from onshore land out to the 12 Nautical Mile territorial sea limit, omitting Northern Ireland, the Republic of Ireland, and the Isle of Man (including its 12NM sea).
_Avoid_: UK extent, GB coastline, British Isles

**Onshore Extent**:
Great Britain's landward boundary terminating at Mean Low Water, used by onshore **Domains** such as `country`, `county_unitary`, `itl1`, `national_park`, `national_landscape`, and `vice_county`.
_Avoid_: land area, dry land, mainland

**Offshore Tile**:
A **Grid Tile** inside the **Great Britain 12NM Extent** that lies seaward of the **Onshore Extent**, carrying country flags (`england`, `wales`, or `scotland`) with zero onshore **Administrative Bridge** rows.
_Avoid_: sea tile, marine tile, ocean tile

## Administrative Enrichment

**Administrative Bridge**:
The many-to-many mapping (`bng_admin_bridge`) linking each **Grid Tile** at a given resolution to every overlapping **Entity** with its overlap area and **Coverage Percentage**.
_Avoid_: join table, lookup table, enrichment table

**Domain**:
A named boundary family in the **Administrative Bridge**, spanning administrative (such as `country`, `county_unitary`, `itl1`, or `westminster_const`), designated (such as `national_park` or `national_landscape`), and ecological (such as `vice_county`) boundaries.
_Avoid_: layer, dataset, category, theme

**Entity**:
A single named boundary unit within a **Domain**, identified by an official code (`entity_code`) and name (`entity_name`), such as `TLI` (`London`), `E09000001` (`City of London`), or `E26000006` (`Peak District`).
_Avoid_: region, area, authority, feature

**Upper-Tier Authority**:
One of the 207 mutually disjoint authorities in the `county_unitary` **Domain** forming a wall-to-wall partition of the **Onshore Extent**: 21 English shire counties (`CTY`), 117 unitary authorities across Great Britain (`UTA`), 36 metropolitan districts (`MTD`), and 33 London boroughs (`LBO`), omitting Greater London Authority (`GLA`) and lower-tier districts (`DIS`).
_Avoid_: county, local authority, district, council

**ITL1 Region**:
One of the 11 International Territorial Level 1 statistical regions of Great Britain (`TLC`–`TLM`) in the `itl1` **Domain**, omitting Northern Ireland (`TLN`).
_Avoid_: NUTS1, GOR, statistical region

**Sliver**:
A 0D point touch, 1D shared edge, or 2D overlap smaller than `1.0 m²` between a **Grid Tile** and an **Entity**, excluded from both country flags and the **Administrative Bridge**.
_Avoid_: edge touch, noise, micro-overlap

**Coverage Percentage**:
The share of a **Grid Tile**'s total area (`intersection_area_m2 / tile_area_m2 * 100`) covered by an **Entity**, which may sum to less than `100%` on coastal tiles.
_Avoid_: land share, overlap ratio, area share

**Boundary Snapshot**:
An immutable, geometry-repaired `EPSG:27700` boundary dataset for a **Domain** or the **Great Britain 12NM Extent**, decoupled from live upstream servers so builds remain reproducible during upstream outages.
_Avoid_: raw dump, boundary backup, cached layer

## Releases

**CalVer**:
Bare Calendar Versioning release tags in `YYYY.0M.MICRO` format (for example `2026.12.1`), with no `v` prefix; `MICRO` increments for extra releases in the same month.
_Avoid_: SemVer, semantic versioning, v-prefixed tag

**Latest**:
The GitHub Release and `/releases/latest/download/` URL path resolving to the newest stable **CalVer** release, distinct from non-latest tags such as `boundaries-cache`.
_Avoid_: current release, newest tag, main release

**Staging Release**:
The non-**Latest** pre-release (`boundaries-cache-staging`) that holds unverified **Release Asset** files for open monthly boundary sync pull requests.
_Avoid_: staging tag, draft release, temporary release

**Promotion**:
The copy of reviewed **Release Asset** files from the **Staging Release** to the non-**Latest** `boundaries-cache` release when a monthly boundary sync pull request merges.
_Avoid_: publish, deployment, release, staging upload

**Release Asset**:
A published file in a **CalVer** release — a **Grid Tile** layer, an **Administrative Bridge**, the **Entity** lookup, a GeoPackage, or a metadata file — with a declared licence and distribution target (GitHub Releases only, permissive mirror, or `vice_county` mirror).
_Avoid_: core release asset, supporting asset, output, resource
