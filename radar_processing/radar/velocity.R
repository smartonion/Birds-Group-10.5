wrap_doppler <- function(x, ni) (x + ni) %% (2 * ni) - ni

valid_reference <- function(p) {
    speed <- sqrt(p$u^2+p$v^2)
    direction <- atan2(p$u,p$v)*180/pi
    !is.na(p$gap) & !p$gap & is.finite(speed) & is.finite(p$ff) & is.finite(p$dd) &
        abs(speed-p$ff)<1e-4 & (speed<1e-6 | abs((direction-p$dd+180)%%360-180)<1e-3) &
        is.finite(p$n) & p$n>=25
}

velocity_products <- function(volume, profile, ids, grid, clutter, cfg, output=".", result_id=NA_character_,
                              gate_observer=NULL) {
    start <- proc.time()[["elapsed"]]
    p <- profile$data
    p$reference_valid <- valid_reference(p)
    sectors <- matrix(0,nrow(p),8)
    sq <- count <- numeric(nrow(p))
    sweeps <- vector("list",length(ids))
    cell_tables <- list()
    errors <- list()
    for (j in seq_along(ids)) {
        scan <- volume$scans[[ids[j]]]
        g <- scan$geo
        ni <- scan$attributes$how$NI
        nyquist <- if (length(ni)==1 && is.finite(ni)) ni else NA_real_
        pars <- scan$params
        sweeps[[j]] <- data.frame(sweep=ids[j],elevation_deg=g$elangle,nyquist_ms=nyquist,
            status="no_usable_velocity",candidate_gates=0L,outside_nyquist=0L,gates=0L,paired=0L)
        if (is.null(pars$VRADH) || !is.finite(nyquist) || nyquist<5) next
        dims <- dim(pars$VRADH)
        if (!all(vapply(pars[c("DBZH","WEATHER","CELL")],function(a) identical(dim(a),dims),logical(1))))
            stop("Doppler and classification ray geometry differ")
        bins <- seq_len(min(dims[1],ceiling((cfg$max_range_km*1050-g$rstart)/g$rscale)))
        r <- g$rstart+(bins-.5)*g$rscale
        distance <- bioRad::beam_distance(r,g$elangle,lat=g$lat)
        h <- bioRad::beam_height(r,g$elangle,lat=g$lat)
        # dh/dr gives the local vertical component along the refracted beam.
        sin_el <- bioRad::beam_height(r+.5,g$elangle,lat=g$lat)-bioRad::beam_height(r-.5,g$elangle,lat=g$lat)
        cosine <- sqrt(pmax(0,1-sin_el^2))
        az <- ((if(is.null(g$astart)) 0 else g$astart)+(seq_len(dims[2])-.5)*g$ascale)%%360
        submat <- function(key) unclass(pars[[key]])[bins,,drop=FALSE]
        obs <- submat("VRADH")
        good <- is.finite(obs) & is.finite(submat("DBZH")) & is.finite(submat("WEATHER")) &
            is.finite(submat("CELL")) & submat("CELL")<1
        sweeps[[j]]$candidate_gates <- sum(good)
        sweeps[[j]]$outside_nyquist <- sum(good & abs(obs)>nyquist+.001)
        ij <- which(good & abs(obs)<=nyquist+.001,arr.ind=TRUE)
        if (!nrow(ij)) next
        b <- ij[,1]; a <- ij[,2]
        theta <- az[a]*pi/180
        cell <- terra::cellFromXY(grid,cbind(distance[b]*sin(theta),distance[b]*cos(theta)))
        layer <- floor((g$height+h[b])/cfg$layer_height_m)+1L
        keep <- !is.na(cell) & distance[b]>=cfg$min_range_km*1000 & distance[b]<=cfg$max_range_km*1000 &
            layer>=1 & layer<=nrow(p)
        keep[keep] <- !clutter[cell[keep]]
        if (!any(keep)) next
        # Keep vertical bins separate even when several layers enter one geographic cell.
        cell <- cell[keep]; layer <- layer[keep]; theta <- theta[keep]; b <- b[keep]
        y <- obs[ij][keep]
        if (!is.null(gate_observer))
            gate_observer(layer,theta,cosine[b],distance[b],y,nyquist)
        predicted <- cosine[b]*(p$u[layer]*sin(theta)+p$v[layer]*cos(theta))
        paired <- p$reference_valid[layer] & is.finite(predicted)
        delta <- wrap_doppler(y-predicted,nyquist)
        delta[!paired] <- NA_real_
        keys <- (layer-1L)*terra::ncell(grid)+cell
        phi <- y*pi/nyquist
        vals <- cbind(n=1,cosine=cos(phi),sine=sin(phi),paired=as.integer(paired),
            expected=ifelse(paired,predicted,0),err2=ifelse(paired,delta^2,0),
            abs_err=ifelse(paired,abs(delta),0),large=as.integer(paired & abs(delta)>5),
            dsin=ifelse(paired,sin(delta*pi/nyquist),0),dcos=ifelse(paired,cos(delta*pi/nyquist),0))
        sums <- rowsum(vals,keys,reorder=TRUE)
        key <- as.integer(rownames(sums))-1L
        concentration <- sqrt(sums[,"cosine"]^2+sums[,"sine"]^2)/sums[,"n"]
        m <- sums[,"paired"]
        residual_r <- sqrt(sums[,"dsin"]^2+sums[,"dcos"]^2)/pmax(1,m)
        cell_tables[[length(cell_tables)+1L]] <- data.frame(sweep=ids[j],cell=key%%terra::ncell(grid)+1L,
            base_m_asl=(key%/%terra::ncell(grid))*cfg$layer_height_m,n=sums[,"n"],paired=m,
            nyquist_ms=nyquist,observed_radial_ms=ifelse(concentration>.01,atan2(sums[,"sine"],sums[,"cosine"])*nyquist/pi,NA),
            phase_concentration=concentration,expected_horizontal_radial_ms=ifelse(m>0,sums[,"expected"]/m,NA),
            residual_ms=ifelse(m>0 & residual_r>.01,atan2(sums[,"dsin"],sums[,"dcos"])*nyquist/pi,NA),
            residual_rms_ms=ifelse(m>0,sqrt(sums[,"err2"]/m),NA),
            residual_mae_ms=ifelse(m>0,sums[,"abs_err"]/m,NA),
            residual_resultant=ifelse(m>0,pmin(1,residual_r),NA),abs_residual_gt5_n=sums[,"large"])
        ann <- distance[b]>=cfg$profile_min_m & distance[b]<=cfg$profile_max_m
        sector <- floor((theta*180/pi)%%360/45)+1L
        # Coverage describes the screened diagnostic sample, distinct from vol2bird's internal fit.
        sectors <- sectors+matrix(tabulate(layer[ann]+(sector[ann]-1L)*nrow(p),nbins=nrow(p)*8),nrow=nrow(p))
        fit <- ann & paired
        if (any(fit)) {
            e <- rowsum(cbind(sq=delta[fit]^2,n=rep(1,sum(fit))),layer[fit])
            k <- as.integer(rownames(e))
            sq[k] <- sq[k]+e[,"sq"]; count[k] <- count[k]+e[,"n"]
        }
        sweeps[[j]]$status <- "observed"
        sweeps[[j]]$gates <- length(y); sweeps[[j]]$paired <- sum(paired)
        errors[[j]] <- delta[paired]
    }
    profile_out <- p[c("height","u","v","ff","dd","n","n_all","gap","sd_vvp","reference_valid")]
    profile_out$sectors_of_8 <- rowSums(sectors>0)
    profile_out$diagnostic_n <- rowSums(sectors)
    profile_out$paired_n <- count
    # Near-stationary vectors retain their native bearing but have poorly determined directions.
    profile_out$direction_below_1ms <- ifelse(p$reference_valid,p$ff<1,NA)
    profile_out$horizontal_residual_rms_ms <- ifelse(count>0,sqrt(sq/count),NA_real_)
    write.csv(profile_out,file.path(output,"velocity_profile.csv"),row.names=FALSE,na="")
    table <- do.call(rbind,cell_tables)
    if (is.null(table)) table <- data.frame(matrix(numeric(),0,14,dimnames=list(NULL,
        c("sweep","cell","base_m_asl","n","paired","nyquist_ms","observed_radial_ms","phase_concentration",
          "expected_horizontal_radial_ms","residual_ms","residual_rms_ms","residual_mae_ms",
          "residual_resultant","abs_residual_gt5_n"))))
    table$result_id <- rep(result_id,nrow(table))
    con <- gzfile(file.path(output,"radial_cells.csv.gz"),"wt")
    tryCatch(write.csv(table,con,row.names=FALSE,na=""),finally=close(con))
    meta <- profile$attributes$how
    e <- unlist(errors)
    list(version="1.1",status=if(length(e)) "paired" else if(nrow(table)) "observed_only" else "no_measurements",
        sweeps=do.call(rbind,sweeps),profile_layers_valid=sum(p$reference_valid),
        runtime_dealiased=as.integer(meta$dealiased),runtime_dealias_option=regmatches(meta$task_args,
            regexpr("dealiasVrad=[^,]+",meta$task_args)),paired_gates=length(e),
        median_absolute_residual_ms=if(length(e)) median(abs(e)) else NA_real_,
        rms_residual_ms=if(length(e)) sqrt(mean(e^2)) else NA_real_,
        seconds=proc.time()[["elapsed"]]-start)
}

