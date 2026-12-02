usable_gates <- function(dbzh, cell, weather) {
    # ODIM undetect is NaN in bioRad; ordinary NA denotes unavailable data.
    is.finite(cell) & cell < 1 & is.finite(weather) & (is.finite(dbzh) | is.nan(dbzh))
}

classified_indices <- function(scans, expected) {
    classified <- vapply(scans, function(s) {
        all(c("CELL", "WEATHER", "DBZH") %in% names(s$params)) &&
            any(is.finite(as.vector(s$params$WEATHER)))
    }, logical(1))
    if (sum(classified) != expected) stop("Unsupported number of classified MistNet sweeps: ", sum(classified))
    which(classified)
}

support_grid <- function(scan, extent, resolution) {
    # Use the same polar gate lookup used internally by integrate_to_ppi.
    f <- getFromNamespace("scan_to_raster", "bioRad")
    if (as.character(packageVersion("bioRad")) != "0.11.0" ||
        !all(c("scan","xlim","ylim","res","param") %in% names(formals(f))))
        stop("Unsupported bioRad scan-to-grid implementation")
    terra::rast(f(scan, xlim=extent, ylim=extent, res=resolution, param="USABLE"))
}

eta_reference_profile <- function(profile) {
    # bioRad 0.11.0 uses dens * rcs for the expected sweep even when overlap uses eta.
    rcs <- bioRad::rcs(profile)
    if (length(rcs)!=1L || !is.finite(rcs) || rcs<=0) stop("Invalid profile radar cross section")
    eta <- profile$data$eta
    reference <- profile$data$dens * rcs
    # The archive stores eta and dens separately as float32. Preserve equivalent native inputs.
    paired <- is.finite(eta) & is.finite(reference)
    if (!identical(is.finite(eta),is.finite(reference)) ||
        any(abs(eta[paired]-reference[paired]) > 2^-23 * pmax(abs(eta[paired]),abs(reference[paired]))))
        profile$data$dens <- eta / rcs
    profile
}

reconstruct <- function(volume, profile, cfg) {
    ids <- classified_indices(volume$scans, cfg$classified_sweeps)
    volume$scans <- volume$scans[ids]
    angles <- bioRad::get_elevation_angles(volume)
    if (any(!is.finite(angles)) || anyDuplicated(angles)) stop("Invalid classified elevation angles")
    extent <- c(-1,1) * cfg$half_width_m
    supports <- vector("list", length(ids))
    for (i in seq_along(ids)) {
        scan <- volume$scans[[i]]
        p <- scan$params
        usable <- usable_gates(as.vector(p$DBZH), as.vector(p$CELL), as.vector(p$WEATHER))
        support <- p$DBZH
        support[] <- as.numeric(usable)
        attr(support, "param") <- "USABLE"
        scan$params$USABLE <- support
        supports[[i]] <- support_grid(scan, extent, cfg$grid_m)
        volume$scans[[i]]$params$DBZH[!usable] <- NA_real_
    }
    bands <- c("VIR","R","overlap","eta_sum","eta_sum_expected")
    if (any(is.finite(profile$data$eta) & profile$data$eta>0)) {
        ppi <- bioRad::integrate_to_ppi(volume, eta_reference_profile(profile), res=cfg$grid_m,
            xlim=extent, ylim=extent, zlim=c(0,cfg$integration_top_m), quantity="eta", param_ppi=bands)
        d <- terra::rast(raster::brick(ppi$data))[[bands]]
    } else {
        # The normalized beam overlap and adjustment are undefined without a positive profile.
        missing <- terra::setValues(supports[[1]],NA_real_)
        d <- do.call(c,rep(list(missing),length(bands)))
        names(d) <- bands
    }
    for (s in supports) terra::compareGeom(d, s)
    counts <- rowSums(do.call(cbind,lapply(supports,terra::values,mat=FALSE)),na.rm=TRUE)
    support <- terra::setValues(d[[1]], counts)
    names(support) <- "support"
    list(raster=c(d,support), angles=angles, indices=ids)
}

radar_quality <- function(z, km, clutter, cfg) {
    needed <- c("VIR","R","overlap","eta_sum_expected","support")
    eligible <- km >= cfg$min_range_km & km <= cfg$max_range_km
    ok <- eligible & rowSums(!is.finite(z[,needed,drop=FALSE]))==0 &
        z[,"support"]>0 & z[,"eta_sum_expected"]>0 & z[,"VIR"]>=0 &
        z[,"R"]>=0 & z[,"R"]<=cfg$max_adjustment & z[,"overlap"]>=cfg$min_overlap
    list(eligible=eligible, before_clutter=ok, valid=ok & !clutter)
}

clutter_cells <- function(path, grid) {
    if (is.null(path)) return(rep(FALSE,terra::ncell(grid)))
    mask <- terra::rast(path)
    if (!all(c("persistent_candidate","nights_observed","nights_flagged") %in% names(mask)) ||
        any(terra::res(mask)!=1000)) stop("Invalid clutter asset")
    flag <- mask[["persistent_candidate"]]
    if (!all(stats::na.omit(terra::values(flag,mat=FALSE)) %in% 0:1)) stop("Invalid candidate flags")
    coarse <- terra::aggregate(terra::ifel(is.na(flag),0,flag),3,fun="max")
    terra::compareGeom(grid,coarse)
    terra::values(coarse,mat=FALSE)>0
}

coarsen <- function(r) {
    if (any(c(nrow(r),ncol(r)) %% 2 != 0)) stop("Grid cannot form complete 2 by 2 blocks")
    terra::aggregate(r,2,fun="mean",na.rm=FALSE)
}

