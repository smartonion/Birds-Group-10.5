library(terra)
library(bioRad)
source("radar/velocity.R")
stopifnot(identical(wrap_doppler(c(-48,48,0),25),c(2,-2,0)))
cfg <- jsonlite::read_json("radar/config.json",simplifyVector=TRUE)
grid <- rast(nrows=54,ncols=54,xmin=-81000,xmax=81000,ymin=-81000,ymax=81000)
u <- 8; v <- 4
p <- data.frame(height=seq(0,3800,200),u=u,v=v,ff=sqrt(u^2+v^2),dd=atan2(u,v)*180/pi,
                n=120,n_all=130,gap=FALSE,sd_vvp=2)
g <- list(height=220,lat=38.7,elangle=0,rstart=10000,rscale=1000,astart=-45,ascale=90)
# At four cardinal bearings the unfolded values are north, east, south and west components.
ni <- 6
obs <- matrix(rep(wrap_doppler(c(v,u,-v,-u),ni),each=10),nrow=10)
pars <- list(VRADH=obs,CELL=obs*0,WEATHER=obs*0,DBZH=obs*0+10)
pars$CELL[1,1] <- 1; pars$DBZH[2,1] <- NaN; pars$VRADH[3,1] <- 12
s <- list(geo=g,attributes=list(how=list(NI=ni)),params=pars)
profile <- list(data=p,attributes=list(how=list(dealiased=0,task_args="dealiasVrad=0,")))
tmp <- tempfile();dir.create(tmp)
run <- function(scan,profile) velocity_products(list(scans=list(scan)),profile,1,grid,rep(FALSE,ncell(grid)),cfg,tmp)
m <- run(s,profile)
stopifnot(m$paired_gates==37,m$sweeps$outside_nyquist==1,m$rms_residual_ms<.001)
cells <- read.csv(file.path(tmp,"radial_cells.csv.gz"))
stopifnot(all(cells$residual_mae_ms<=cells$residual_rms_ms+1e-10),all(cells$abs_residual_gt5_n==0))
# Ordinary fitting of folded observations biases even a noiseless reference.
theta <- seq(0,2*pi,length.out=361)[-361]
x <- cbind(sin(theta),cos(theta))
truth <- c(12,4)
folded <- wrap_doppler(as.vector(x%*%truth),6)
biased <- qr.solve(x,folded)
stopifnot(sqrt(sum((truth-biased)^2))>8,max(abs(wrap_doppler(folded-x%*%truth,6)))<1e-10)
p$gap <- TRUE
profile$data <- p
stopifnot(run(s,profile)$status=="observed_only")
s$attributes$how$NI <- NULL
stopifnot(run(s,profile)$status=="no_measurements")
message("Passed cardinal bearings, folded velocities, precipitation/undetect rejection, missing Nyquist and profile-gap checks.")

