# Run once in a clean R 4.4.1 library. Normal scan processing never installs software.
if (getRversion()!="4.4.1") stop("Use R 4.4.1 to restore the validated environment")
options(repos=c(CRAN="https://cloud.r-project.org"),timeout=1800)
args <- commandArgs(trailingOnly=TRUE)
stage <- if (length(args)) match.arg(args[1],c("packages","native","model","all")) else "all"
if (stage %in% c("all","packages")) {
    if (!requireNamespace("renv",quietly=TRUE)) install.packages("renv")
    renv::restore(lockfile="environment/renv.lock",library=.libPaths()[1],prompt=FALSE)
}
if (stage %in% c("all","native") && !vol2birdR::mistnet_exists())
    vol2birdR::install_mistnet(version="2.14.0",timeout=1800)
if (stage %in% c("all","model")) {
    model <- file.path(vol2birdR::torch_install_path(),"data","mistnet_nexrad.pt")
    if (!file.exists(model)) vol2birdR::install_mistnet_model(from_url="https://mistnet.s3.amazonaws.com/mistnet_nexrad.pt")
    expected <- "4658d1921cd408c98039933593904a4735c504b54e2e70522db0d36e93aaa35b"
    if (!identical(digest::digest(file=model,algo="sha256",serialize=FALSE),expected)) stop("Unexpected MistNet weights")
}

