args <- commandArgs(TRUE)
here <- dirname(normalizePath(sub("^--file=", "", grep("^--file=",commandArgs(),value=TRUE)[1])))
source(file.path(here,"science.R"))
proj <- system.file("proj",package="terra")
if (file.exists(file.path(proj,"proj.db"))) Sys.setenv(PROJ_LIB=proj,PROJ_DATA=proj)
suppressPackageStartupMessages({library(terra); library(bioRad)})
write_json <- function(x,path) jsonlite::write_json(x,path,auto_unbox=TRUE,digits=NA,na="null",null="null",pretty=TRUE)
runtime <- function() {
    packages <- c("bioRad","vol2birdR","terra","raster","sp","sf","jsonlite","rhdf5")
    versions <- lapply(setNames(packages,packages),function(p) as.character(packageVersion(p)))
    if (versions$bioRad!="0.11.0" || versions$vol2birdR!="1.3.2") stop("Unvalidated bioRad or vol2birdR version")
    base <- vol2birdR::torch_install_path()
    model <- file.path(base,"data","mistnet_nexrad.pt")
    if (!vol2birdR::mistnet_installed(model)) stop("MistNet runtime or model missing")
    torchlib <- list.files(file.path(base,"lib"),"^(lib)?torch_cpu[.](so|dll)$",full.names=TRUE)
    mistlib <- list.files(file.path(base,"lib"),"^(lib)?mistnet[.](so|dll)$",full.names=TRUE)
    if (length(torchlib)!=1 || length(mistlib)!=1) stop("Missing CPU runtime library")
    list(R=as.character(getRversion()),packages=versions,geospatial=as.list(terra::gdal(lib="all")),
         platform=R.version$platform,model=model,torch=torchlib,mistnet=mistlib)
}

run_scan <- function(job) {
    cfg <- job$config
    warnings <- character()
    clock <- function() unname(proc.time()["elapsed"])
    start <- clock()
    result <- withCallingHandlers({
        seg <- tempfile(fileext=".h5")
        profile <- bioRad::calculate_vp(job$input,pvolfile_out=seg,mistnet=TRUE,
            local_mistnet=job$model,dual_pol=TRUE,single_pol=FALSE,range_min=cfg$profile_min_m,
            range_max=cfg$profile_max_m,n_layer=cfg$layers,h_layer=cfg$layer_height_m)
        prof_end <- clock()
        volume <- bioRad::read_pvolfile(seg,verbose=FALSE)
        load_end <- clock()
        for (obj in list(profile,volume)) {
            if (obj$radar!=job$station || format(obj$datetime,"%Y-%m-%dT%H:%M:%SZ",tz="UTC")!=job$utc)
                stop("Decoded station or timestamp differs from input header")
        }
        if (!identical(profile$attributes$how$height_reference,"sea") ||
            !isTRUE(all.equal(profile$data$height,seq(0,by=cfg$layer_height_m,length.out=cfg$layers))))
            stop("Unexpected vertical profile height reference or levels")
        map <- reconstruct(volume,profile,cfg)
        reconstructed <- clock()
        d <- map$raster
        grid <- d[[1]]
        stopifnot(!is.lonlat(grid),nzchar(crs(grid)),all(res(grid)==cfg$grid_m))
        xy <- xyFromCell(grid,seq_len(ncell(grid)))
        km <- sqrt(rowSums(xy^2))/1000
        clutter <- clutter_cells(job$mask,grid)
        z <- values(d)
        qc <- radar_quality(z,km,clutter,cfg)
        flags <- setValues(c(grid,grid,grid,grid),
            cbind(km,as.integer(qc$eligible),as.integer(clutter),as.integer(qc$valid)))
        names(flags) <- c("distance_km","within_range","clutter_candidate","radar_valid")
        vir <- setValues(grid,ifelse(qc$valid,z[,"VIR"],NA_real_))
        names(vir) <- "VIR"
        summary <- bioRad::integrate_profile(profile)
        regional <- as.list(summary[1,c("vir","rtr","ff","dd","u","v","height")])
        qc_end <- clock()
        tab <- profile$data
        for (key in names(tab)) {
            if (is.numeric(tab[[key]]) && any(is.nan(tab[[key]]))) {
                undetect <- is.nan(tab[[key]])
                tab[[key]] <- as.character(tab[[key]])
                tab[[key]][undetect] <- "NaN"
            }
        }
        write.csv(tab,"profile.csv",row.names=FALSE,na="")
        write_json(regional,"regional.json")
        save_raster <- function(r,name) {
            writeRaster(r,name,datatype="FLT4S",gdal="COMPRESS=DEFLATE")
            back <- rast(name)
            stopifnot(compareGeom(r,back),identical(names(r),names(back)),
                      identical(is.finite(values(r)),is.finite(values(back))))
        }
        save_raster(c(d,flags),"diagnostics.tif")
        save_raster(vir,"vir_3km.tif")
        if (cfg$aggregate_6km) save_raster(coarsen(vir),"vir_6km.tif")
        coverage <- list(total=ncell(grid),eligible=sum(qc$eligible),before_clutter=sum(qc$before_clutter),
            retained=sum(qc$valid),retained_km2=sum(qc$valid)*(cfg$grid_m/1000)^2)
        fraction <- function(group) as.list(tapply(seq_along(km),group,function(i) {
            n <- sum(qc$eligible[i])
            if (n) sum(qc$valid[i])/n else NA_real_
        }))
        coverage$quadrant_fractions <- fraction(paste0(ifelse(xy[,2]>0,"N","S"),ifelse(xy[,1]>0,"E","W")))
        coverage$range_fractions <- fraction(ifelse(km<=35,"within_35km","beyond_35km"))
        if (isTRUE(job$velocity)) {
            source(file.path(here,"velocity.R"),local=TRUE)
            vel <- velocity_products(volume,profile,map$indices,grid,clutter,cfg,result_id=job$result_id)
            write_json(vel,"velocity.json")
        }
        center <- volume$geo
        definition <- list(crs=crs(grid),extent_m=as.vector(ext(grid)),rows=nrow(grid),columns=ncol(grid),
            spacing_m=cfg$grid_m,longitude=center$lon,latitude=center$lat,antenna_m_asl=center$height)
        if (!any(is.finite(profile$data$eta))) {
            regional[c("vir","rtr","ff","dd","u","v","height")] <- rep(list(NA_real_),7)
            write_json(regional,"regional.json")
        }
        screened <- vapply(volume$scans[map$indices],function(s) {
            detected <- is.finite(s$params$DBZH) & is.finite(s$params$WEATHER) & is.finite(s$params$CELL)
            c(detected=sum(detected),removed=sum(detected & s$params$CELL>=1))
        },numeric(2))
        counts <- rowSums(screened)
        weather <- list(classified_detected_gates=unname(counts[1]),weather_or_fringe=unname(counts[2]),
            fraction=if(counts[1]) unname(counts[2]/counts[1]) else NA_real_)
        list(regional=regional,grid=definition,coverage=coverage,weather_screen=weather,classified_elevations_deg=map$angles,
            sweep_indices=map$indices,segmented_bytes=file.info(seg)$size,
            effective_vol2bird_options=sub("mistNetPath=[^,]*","mistNetPath=<model>",profile$attributes$how$task_args),
            timing_s=list(mistnet_and_profile=prof_end-start,segmented_read=load_end-prof_end,
                reconstruction=reconstructed-load_end,screening_and_summary=qc_end-reconstructed,output=clock()-qc_end))
    },warning=function(w) warnings <<- unique(c(warnings,conditionMessage(w))))
    result$warnings <- as.list(warnings)
    result
}
if (args[1]=="env") {
    write_json(runtime(),args[2])
} else if (args[1]=="process") {
    write_json(run_scan(jsonlite::read_json(args[2],simplifyVector=TRUE)),"science.json")
} else if (args[1]=="export") {
    m <- jsonlite::read_json(args[2],simplifyVector=TRUE)
    resolution <- as.integer(args[4])
    r <- rast(file.path(dirname(args[2]),"diagnostics.tif"))
    if (resolution==6000) {
        coarse <- rast(file.path(dirname(args[2]),"vir_6km.tif"))
        metrics <- terra::aggregate(r[[c("support","R","overlap","distance_km")]],2,fun="mean",na.rm=FALSE)
        flag <- ifel(is.finite(coarse),1,0)
        r <- c(coarse,metrics,flag)
        names(r) <- c("VIR","support","R","overlap","distance_km","radar_valid")
    }
    v <- values(r)
    i <- which(v[,"radar_valid"]==1)
    xy <- xyFromCell(r,i)
    ll <- if(length(i)) crds(project(vect(xy,crs=crs(r)),"EPSG:4326")) else matrix(numeric(),0,2)
    records <- data.frame(scan_id=rep(m$scan_id,length(i)),result_id=rep(m$result_id,length(i)),station=rep(m$station,length(i)),
        utc=rep(m$utc,length(i)),cell_id=if(length(i)) paste(args[5],i,sep="-") else character(),
        x_m=xy[,1],y_m=xy[,2],longitude=ll[,1],latitude=ll[,2],grid_m=rep(resolution,length(i)),
        v[i,c("VIR","support","R","overlap","distance_km","radar_valid"),drop=FALSE])
    write.csv(records,args[3],row.names=FALSE)
} else stop("Unknown worker operation")

