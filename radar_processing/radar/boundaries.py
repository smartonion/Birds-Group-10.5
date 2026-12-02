"""Export the complete radar grid as WGS84 cell boundaries."""
import argparse
from pathlib import Path
import tempfile
from .context import grid_id
from .processor import HERE, read_json, validate_result, rscript
import subprocess


def export(manifest, output, resolution=6000):
    path=Path(manifest).resolve()
    m=validate_result(path.parent)
    grid=grid_id(m["station"],m["grid"],resolution)
    destination=Path(output).resolve()
    destination.parent.mkdir(parents=True,exist_ok=True)
    if destination.exists():
        raise FileExistsError(destination)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        temp=Path(tmp)/"grid.geojson"
        subprocess.run([rscript(),"--vanilla",str(HERE/"boundaries.R"),str(path),str(resolution),grid,str(temp)],check=True)
        temp.rename(destination)
    return destination


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("manifest");p.add_argument("output")
    p.add_argument("--resolution",type=int,choices=(3000,6000),default=6000)
    a=p.parse_args()
    print(export(a.manifest,a.output,a.resolution))

