args <- commandArgs(trailingOnly=TRUE)
suppressPackageStartupMessages(library(terra))
r <- rast(file.path(args[1], "diagnostics.tif"))
metrics <- c("R", "overlap", "support", "distance_km")
d <- as.data.frame(values(r))
stopifnot(all(c("VIR", metrics, "radar_valid") %in% names(d)))
names(d)[names(d) == "VIR"] <- "unscreened_VIR"
write.csv(data.frame(cell=seq_len(nrow(d)), d), file.path(args[2], "diag3000.csv"),
          row.names=FALSE, na="")
coarse <- aggregate(r[[metrics]], 2, fun="mean", na.rm=FALSE)
v <- as.data.frame(values(coarse))
write.csv(data.frame(cell=seq_len(nrow(v)), v), file.path(args[2], "diag6000.csv"),
          row.names=FALSE, na="")
