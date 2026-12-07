# Reused KLSX paired-product functions from the scientific processor.
rank_associations <- function(vir, light, distance, min_cells=25L) {
    stopifnot(length(vir)==length(light),length(distance$radar)==length(vir),
              is.null(distance$city) || length(distance$city)==length(vir))
    ok <- is.finite(vir) & is.finite(light)
    ans <- c(cells=sum(ok),median_vir=NA_real_,raw=NA_real_,range_adjusted=NA_real_,
             range_city_adjusted=NA_real_)
    if (any(ok)) ans["median_vir"] <- median(vir[ok])
    if (sum(ok)<min_cells || length(unique(vir[ok]))<2 || length(unique(light[ok]))<2) return(ans)
    a <- rank(vir[ok])
    b <- rank(light[ok])
    ans["raw"] <- cor(a,b)
    basis <- function(d) {
        d <- d[ok]
        if (any(!is.finite(d)) || length(unique(d))<4L) return(NULL)
        tryCatch(splines::ns(d,df=3),error=function(e) NULL)
    }
    partial <- function(x) {
        aa <- lm.fit(x,a)$residuals
        bb <- lm.fit(x,b)$residuals
        if (sd(aa)<1e-10 || sd(bb)<1e-10) return(NA_real_)
        cor(aa,bb)
    }
    radar <- basis(distance$radar)
    if (is.null(radar)) return(ans)
    ans["range_adjusted"] <- partial(cbind(1,radar))
    city <- basis(distance$city)
    if (!is.null(city)) ans["range_city_adjusted"] <- partial(cbind(1,radar,city))
    ans
}

weighted_median <- function(x,w) {
    if (!length(x)) return(NA_real_)
    idx <- order(x)
    x[idx][which(cumsum(w[idx])>=sum(w)/2)[1]]
}

lighting_categories <- function(vir,light,area,domain,breaks) {
    known <- domain & is.finite(light)
    observed <- known & is.finite(vir)
    levels <- findInterval(light,breaks)
    total_area <- sum(area[observed]); total <- sum(vir[observed]*area[observed])
    do.call(rbind,lapply(0:length(breaks),function(k) {
        eligible <- known & levels==k
        v <- observed & levels==k
        a <- sum(area[v]); ea <- sum(area[eligible]); integral <- sum(vir[v]*area[v])
        data.frame(category=k,lower_nw=if(k>0) breaks[k] else NA_real_,
            upper_nw=if(k<length(breaks)) breaks[k+1] else NA_real_,eligible_cells=sum(eligible),
            observed_cells=sum(v),eligible_area_km2=ea,observed_area_km2=a,
            completeness=if(ea>0) a/ea else NA_real_,
            mean_vir=if(a>0) integral/a else NA_real_,median_vir=weighted_median(vir[v],area[v]),
            integrated_reflectivity_cm2=if(a>0) integral else NA_real_,
            area_share=if(total_area>0) a/total_area else NA_real_,
            reflectivity_share=if(total>0) integral/total else NA_real_,
            relative_concentration=if(total>0 && a>0) (integral/total)/(a/total_area) else NA_real_)
    }))
}

radial_light <- function(path,light,domain,grid,breaks,dist,xy) {
    if(!file.exists(path)) return(list(status="unavailable"))
    d <- read.csv(path)
    if (!nrow(d)) return(list(status="no_paired_gates"))
    d <- d[domain[d$cell] & is.finite(light[d$cell]) & d$paired>0,,drop=FALSE]
    d$category <- findInterval(light[d$cell],breaks)
    d <- d[d$category %in% c(0,length(breaks)),,drop=FALSE]
    if (!nrow(d)) return(list(status="no_extreme_categories"))
    # Control azimuth quadrant, tilt, 200 m altitude bin and 10 km range band before comparing intensity classes.
    d$stratum <- interaction(d$sweep,d$base_m_asl,floor(dist[d$cell]/10),
        xy[d$cell,1]>0,xy[d$cell,2]>0,drop=TRUE)
    fields <- c("residual_rms_ms",intersect(c("residual_mae_ms","residual_resultant"),names(d)))
    if ("abs_residual_gt5_n" %in% names(d)) {
        d$large_fraction <- d$abs_residual_gt5_n/d$paired
        fields <- c(fields,"large_fraction")
    }
    contrasts <- lapply(split(d,d$stratum),function(s) {
        dim <- s[s$category==0,,drop=FALSE]; bright <- s[s$category==length(breaks),,drop=FALSE]
        if (nrow(dim)<3 || nrow(bright)<3) return(NULL)
        result <- c(dim_cells=nrow(dim),bright_cells=nrow(bright))
        for (f in fields) result[f] <- mean(bright[[f]])-mean(dim[[f]])
        result
    })
    m <- do.call(rbind,contrasts)
    if(is.null(m)) return(list(status="insufficient_common_geometry",strata=0))
    list(status="descriptive",strata=nrow(m),dim_cell_layers=sum(m[,"dim_cells"]),
         bright_cell_layers=sum(m[,"bright_cells"]),median_bright_minus_dim=as.list(apply(m[,fields,drop=FALSE],2,median)))
}

args <- commandArgs(TRUE)
d <- read.csv(file.path(args[1],"cells.csv"), na.strings=c("","NA"))
out <- list()
for (block in split(d,interaction(d$source,d$kind,d$grid_m,drop=TRUE))) {
    groups <- split(block,block$subject)
    common <- Reduce(intersect,lapply(groups,function(g) g$cell[is.finite(g$vir) & is.finite(g$light) & g$domain==1]))
    for (g in groups) {
        g <- g[order(g$cell),]
        for (footprint in c("observed","common")) {
            domain <- g$domain==1
            if (footprint=="common") domain <- domain & g$cell %in% common
            ok <- domain & is.finite(g$vir) & is.finite(g$light)
            cat <- lighting_categories(g$vir,g$light,g$area_km2,domain,c(1,10))
            assoc <- rank_associations(ifelse(domain,g$vir,NA_real_),g$light,list(radar=g$distance_km))
            flow <- list(status="unavailable")
            if (g$source[1]=="scan" && g$grid_m[1]==3000 && footprint=="observed") {
                flow <- radial_light(file.path(args[1],paste0(g$subject[1],".csv")),
                    g$light,domain,NULL,c(1,10),g$distance_km,as.matrix(g[c("x_m","y_m")]))
            }
            high <- ok & g$vir>=10000 & g$light>=10
            out[[length(out)+1L]] <- list(subject=g$subject[1],source=g$source[1],night=g$night[1],
                kind=g$kind[1],grid_m=g$grid_m[1],footprint=footprint,paired=sum(ok),
                overlap_cells=sum(high),overlap_km2=sum(g$area_km2[high]),categories=cat,
                associations=as.list(assoc),doppler=flow)
        }
    }
}
jsonlite::write_json(out,file.path(args[1],"results.json"),digits=NA,na="null",auto_unbox=TRUE)

