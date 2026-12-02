args <- commandArgs(TRUE)
library(terra)
grid <- rast(file.path(dirname(args[1]),"vir_3km.tif"))
if (as.integer(args[2])==6000L) grid <- aggregate(grid,2)
values(grid) <- seq_len(ncell(grid))
names(grid) <- "cell"
# Densify the original projected square before converting its edges to geographic coordinates.
geom <- as.polygons(grid,aggregate=FALSE)
geom$cell_id <- paste(args[3],geom$cell,sep="-")
geom$grid_m <- as.integer(args[2])
geom <- project(densify(geom,interval=1000),"EPSG:4326")
writeVector(geom,args[4],filetype="GeoJSON")

