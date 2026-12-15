"""Hex EWKB (SRID 4326, 2D) conversion, the wire format of the data API."""
import shapely
from shapely.geometry.base import BaseGeometry

SRID = 4326


def to_ewkb_hex(geom: BaseGeometry, srid: int = SRID) -> str:
    """Encode a 2D shapely geometry as hex EWKB carrying ``srid``.

    No repair, forcing or reprojection: a Z geometry raises ValueError.
    """
    if shapely.has_z(geom):
        raise ValueError("Z geometries are not accepted; the API is 2D only")
    return shapely.to_wkb(shapely.set_srid(geom, srid), hex=True, include_srid=True)


def from_ewkb_hex(value: str) -> BaseGeometry:
    """Decode hex EWKB; the result carries its SRID (``shapely.get_srid``).

    Raises ValueError if the payload has no SRID (plain WKB).
    """
    geom = shapely.from_wkb(value)
    if shapely.get_srid(geom) == 0:
        raise ValueError("EWKB has no SRID")
    return geom
