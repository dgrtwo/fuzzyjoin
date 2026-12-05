# Run with Rscript tools/benchmark-geo.R after installing this branch and dbscan.
stopifnot(requireNamespace("dbscan", quietly = TRUE))

compare <- function(x, y, km) {
  join <- function(...) {
    fuzzyjoin::geo_inner_join(x, y, by = c("lon", "lat"), unit = "km",
                              max_dist = km, distance_col = "distance", ...)
  }
  reference <- join(r = 6378137)
  stopifnot(identical(reference, join()))
  elapsed <- matrix(NA_real_, nrow = 7, ncol = 2,
                    dimnames = list(NULL, c("exhaustive_ms", "indexed_ms")))
  for (rep in seq_len(nrow(elapsed))) {
    for (arm in if (rep %% 2) 1:2 else 2:1) {
      gc()
      start <- proc.time()[["elapsed"]]
      if (arm == 1) join(r = 6378137) else join()
      elapsed[rep, arm] <- 1000 * (proc.time()[["elapsed"]] - start)
    }
  }
  c(pairs = nrow(reference), apply(elapsed, 2, median))
}

q <- datasets::quakes
x <- data.frame(id = seq_len(nrow(q)), lon = (q$long + 180) %% 360 - 180, lat = q$lat)
set.seed(182)
a <- data.frame(id = 1:1000, lon = runif(1000, -180, 180),
                lat = asin(runif(1000, -1, 1)) * 180 / pi)
b <- transform(a, lat = lat + runif(1000, -0.005, 0.005))
print(rbind(quakes_5km = compare(x, x, 5),
            world_1km = compare(a, b, 1),
            world_all_pairs = compare(a[1:210, ], b[1:210, ], 21000)))
