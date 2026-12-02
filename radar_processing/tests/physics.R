# Synthetic discriminator for the pinned integration path, independent of research fixtures.
suppressPackageStartupMessages({library(bioRad); library(terra)})
source("radar/science.R")
stopifnot(as.character(packageVersion("bioRad"))=="0.11.0")
data("example_vp",package="bioRad")
p <- example_vp
p$data$eta[] <- 200
p$data$dens[] <- 50/bioRad::rcs(p)
before <- p$data
v <- read_pvolfile(system.file("extdata","volume.h5",package="bioRad"),verbose=FALSE)
v$scans <- v$scans[1]
s <- v$scans[[1]]
class_field <- s$params$DBZH
class_field[] <- 0
s$params$WEATHER <- class_field
s$params$CELL <- class_field
s$params$DBZH[1:2] <- c(NA_real_,NaN)
v$scans[[1]] <- s
cfg <- list(grid_m=3000,half_width_m=30000,classified_sweeps=1,integration_top_m=4000)
old <- integrate_to_ppi(v,p,res=3000,xlim=c(-30000,30000),ylim=c(-30000,30000),
                        quantity="eta",zlim=c(0,4000))
old <- values(rast(raster::brick(old$data)))
corrected <- values(reconstruct(v,p,cfg)$raster)
ok <- is.finite(old[,"R"]) & old[,"eta_sum_expected"]>0 & old[,"eta_sum"]>0
stopifnot(any(ok))
same <- function(x,y) stopifnot(isTRUE(all.equal(as.numeric(x),as.numeric(y),tolerance=1e-10)))
same(corrected[ok,"eta_sum_expected"],4*old[ok,"eta_sum_expected"])
same(corrected[ok,"R"],old[ok,"R"]/4)
same(corrected[ok,"VIR"],old[ok,"VIR"]/4)
same(corrected[,"eta_sum"],old[,"eta_sum"])
same(corrected[,"overlap"],old[,"overlap"])
stopifnot(identical(before,p$data))
helper <- getFromNamespace("add_expected_eta_to_scan","bioRad")
gate <- helper(s,p,quantity="eta")
stopifnot(is.na(gate$params$eta[1]),is.nan(gate$params$eta[2]),
          identical(as.numeric(gate$params$eta_expected[1]),0))
# Use an illuminated range gate to check the positive expected term for a supported undetect.
i <- which(as.numeric(gate$params$eta_expected)>1)[1]
s$params$DBZH[i] <- NaN
gate <- helper(s,p,quantity="eta")
same(gate$params$eta_expected[i],200)
same(dbz_to_eta(10,10)/dbz_to_eta(0,10),10)
cat("Synthetic eta denominator, VIR/R, overlap, gate states, and dBZ checks passed.\n")
