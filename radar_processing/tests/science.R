library(terra)
source("radar/science.R")
cfg <- jsonlite::read_json("radar/config.json",simplifyVector=TRUE)
stopifnot(identical(usable_gates(c(1,NaN,NA,1,1,1),c(0,0,0,1,2,0),c(1,1,1,1,1,NA)),
                    c(TRUE,TRUE,FALSE,FALSE,FALSE,FALSE)))
stopifnot(inherits(try(classified_indices(list(),5),silent=TRUE),"try-error"))
grid <- rast(nrows=4,ncols=4,xmin=-6000,xmax=6000,ymin=-6000,ymax=6000,
             crs="+proj=aeqd +lat_0=38 +lon_0=-90 +units=m +datum=WGS84")
v <- setValues(grid,1:16)
v[1] <- NA_real_
stopifnot(sum(is.finite(values(coarsen(v))))==3)
z <- cbind(VIR=c(0,-1,1,1,NA,1,1,1),support=c(1,1,0,1,1,1,1,1),
           eta_sum_expected=c(1,1,1,0,1,1,1,1),R=c(1,1,1,1,1,11,1,1),overlap=c(rep(.5,6),.4,.5))
ok <- radar_quality(z,rep(20,8),c(rep(FALSE,7),TRUE),cfg)$valid
stopifnot(identical(ok,c(TRUE,rep(FALSE,7))))
stopifnot(inherits(try(clutter_cells("radar/assets/KLSX.tif",grid),silent=TRUE),"try-error"))
cat("Gate states, classified sweeps, radar quality, mask geometry and aggregation passed.\n")

