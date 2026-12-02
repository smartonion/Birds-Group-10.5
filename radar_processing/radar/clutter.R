args <- commandArgs(TRUE)
if (length(args)!=3) stop("Usage: Rscript radar/clutter.R training.csv station output-directory")
here <- dirname(normalizePath(sub("^--file=","",grep("^--file=",commandArgs(),value=TRUE)[1])))
library(terra)

build_clutter <- function(training, cfg) {
    # Named groups of calibrated 1 km lowest-sweep DBZH rasters from independent quiet nights.
    if (length(unique(names(training)))!=length(training) || length(training)<cfg$min_nights)
        stop("Expected distinct training nights")
    grid <- terra::rast(training[[1]][1])[["DBZH"]]
    if (any(terra::res(grid)!=1000)) stop("Expected a 1 km training grid")
    if (terra::is.lonlat(grid) || !grepl("Azimuthal Equidistant",terra::crs(grid),ignore.case=TRUE))
        stop("Expected a radar-centered azimuthal equidistant grid in meters")
    xy <- terra::xyFromCell(grid,seq_len(terra::ncell(grid)))
    km <- sqrt(rowSums(xy^2))/1000
    inside <- km>=cfg$training_min_km & km<=cfg$training_max_km
    nights_hit <- nights_seen <- integer(terra::ncell(grid))
    for (paths in training) {
        if (!length(paths) || anyDuplicated(paths)) stop("Invalid training scan list")
        hit <- seen <- integer(length(km))
        for (p in paths) {
            r <- terra::rast(p)[["DBZH"]]
            terra::compareGeom(r,grid)
            v <- terra::values(r,mat=FALSE)
            excess <- terra::values(r-terra::focal(r,w=cfg$local_window,fun="median",na.rm=TRUE),mat=FALSE)
            observed <- is.finite(v)&is.finite(excess)
            seen <- seen+observed
            hit <- hit+(observed & v>=cfg$min_dbz & excess>=cfg$min_excess_db)
        }
        threshold <- ceiling(cfg$min_scan_fraction*length(paths))
        nights_hit <- nights_hit+(hit>=threshold)
        nights_seen <- nights_seen+(seen>=threshold)
    }
    flags <- cbind(persistent_candidate=as.integer(nights_hit>=cfg$min_nights),
                   nights_flagged=nights_hit,nights_observed=nights_seen)
    flags[!inside,] <- NA_integer_
    r <- terra::setValues(c(grid,grid,grid),flags)
    names(r) <- colnames(flags)
    r
}

jobs <- read.csv(args[1])
if (!all(c("night","scan","file","station") %in% names(jobs)) || !nrow(jobs) || anyDuplicated(jobs$scan) ||
    any(jobs$station!=args[2]) || any(substr(jobs$scan,1,4)!=args[2])) stop("Invalid training manifest")
cfg <- jsonlite::read_json(file.path(here,"config.json"),simplifyVector=TRUE)$clutter
r <- build_clutter(split(jobs$file,jobs$night),cfg)
dest <- args[3]
if (file.exists(dest)) stop("Asset destination exists")
dir.create(dirname(dest),recursive=TRUE,showWarnings=FALSE)
stage <- tempfile(tmpdir=dirname(dest))
dir.create(stage)
name <- paste0(args[2],".tif")
path <- file.path(stage,name)
writeRaster(r,path,datatype="INT1U")
meta <- list(station=args[2],version="1.0",file=name,sha256=digest::digest(file=path,algo="sha256",serialize=FALSE),
             geometry=list(crs=crs(r),extent_m=as.vector(ext(r)),grid_m=res(r)[1]),
             training=jobs[,setdiff(names(jobs),"file"),drop=FALSE],parameters=cfg,bands=names(r))
jsonlite::write_json(meta,file.path(stage,paste0(args[2],".json")),auto_unbox=TRUE,pretty=TRUE)
if (!file.rename(stage,dest)) stop("Asset publication failed")

