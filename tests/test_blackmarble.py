import pytest

from radar_stream.blackmarble import cell_records, native_screen


def test_direct_screen_preserves_zero_and_rejects_fill_cloud_poor_quality_and_snow():
    np = pytest.importorskip("numpy")
    raw = np.array([0,2,-999.9,3,4,5,6,7,8])
    mandatory = np.array([0,0,0,1,0,0,0,0,0])
    cloud = np.array([48,48,48,48,240,48,65535,49,16])
    snow = np.array([0,0,0,0,0,1,0,0,0])
    radiance, valid = native_screen(raw, mandatory, cloud, snow, dict(scale=1,offset=0,fill=-999.9,cloud_fill=65535))
    assert radiance[valid].tolist() == [0,2]


def test_coarse_cell_weights_actual_valid_area_and_preserves_missing():
    cells = [dict(cell_id=f"g-{i}",parent_cell_id="p-1") for i in range(4)]
    rows = cell_records(cells, [10]*4, [10,2,0,0], [20,20,0,0])
    assert rows[2]["radiance"] is None
    assert rows[-1]["radiance"] == pytest.approx(40/12)
    assert rows[-1]["valid_area_fraction"] == pytest.approx(.3)
