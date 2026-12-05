#' Join two tables based on a geo distance of longitudes and latitudes
#'
#' This allows joining based on combinations of longitudes and latitudes. If you
#' are using a distance metric that is *not* based on latitude and longitude,
#' use \code{\link{distance_join}} instead. Distances are calculated based on
#' the \code{distHaversine}, \code{distGeo}, \code{distCosine}, etc methods in
#' the geosphere package.
#'
#' @param x A tbl
#' @param y A tbl
#' @param by Columns by which to join the two tables
#' @param max_dist Maximum distance to use for joining
#' @param method Method to use for computing distance: one of "haversine"
#'   (default), "geo", "cosine", "meeus", "vincentysphere", "vincentyellipsoid"
#' @param unit Unit of distance for threshold (default "miles")
#' @param mode One of "inner", "left", "right", "full" "semi", or "anti"
#' @param distance_col If given, will add a column with this name containing the
#'   geographical distance between the two
#' @param ... Extra arguments passed on to the distance method
#'
#' @details "Haversine" was chosen as default since in some tests it is
#'   approximately the fastest method. Note that by far the slowest method is
#'   vincentyellipsoid, and on fuzzy joins should only be used when there are
#'   very few pairs and accuracy is imperative.
#'
#'   When dbscan is installed, the default Haversine join can use a spatial
#'   index to find nearby candidates. The distance and cutoff are still
#'   computed with geosphere.
#'
#'   If you need to use a custom geo method, you may want to write it directly
#'   with the \code{multi_by} and \code{multi_match_fun} arguments to
#'   \code{fuzzy_join}.
#'
#' @importFrom utils data
#'
#' @examples
#'
#' library(dplyr)
#' data("state")
#'
#' # find pairs of US states whose centers are within
#' # 200 miles of each other
#' states <- tibble::tibble(state = state.name,
#'                  longitude = state.center$x,
#'                  latitude = state.center$y)
#'
#' s1 <- rename(states, state1 = state)
#' s2 <- rename(states, state2 = state)
#'
#' pairs <- s1 %>%
#'   geo_inner_join(s2, max_dist = 200) %>%
#'   filter(state1 != state2)
#'
#' pairs
#'
#' # plot them
#' library(ggplot2)
#' ggplot(pairs, aes(x = longitude.x, y = latitude.x,
#'                   xend = longitude.y, yend = latitude.y)) +
#'   geom_segment(color = "red") +
#'   annotation_borders("state") +
#'   theme_void()
#'
#' # also get distances
#' s1 %>%
#'   geo_inner_join(s2, max_dist = 200, distance_col = "distance")
#'
#'
#' @export
geo_join <- function(x, y, by = NULL, max_dist,
                     method = c("haversine", "geo", "cosine", "meeus",
                                "vincentysphere", "vincentyellipsoid"),
                     unit = c("miles", "km"),
                     mode = "inner",
                     distance_col = NULL,
                     ...) {
  method <- match.arg(method)
  unit <- match.arg(unit)

  # make sure longitude and latitude are in the right order
  by <- common_by(by, x, y)
  by <- lapply(by, function(e) {
    if (length(e) != 2) {
      stop("Trying to join on ", paste(e, collapse = ", "),
           "; geo_join needs exactly two columns (latitude and longitude)")
    }
    firstthree <- stringr::str_extract(stringr::str_to_lower(e), "(lon|lat)")
    colmatches <- match(c("lon", "lat"), firstthree)

    if (any(is.na(colmatches)) || length(unique(colmatches)) != 2) {
      message("Could not determine which is lon/lat, using in given order")
      e
    } else {
      e[colmatches]
    }
  })

  match_fun <- function(v1, v2) {
    if (method == "geo") {
      d <- geosphere::distGeo(v1, v2, ...)
    } else if (method == "haversine") {
      d <- geosphere::distHaversine(v1, v2, ...)
    } else if (method == "cosine") {
      d <- geosphere::distCosine(v1, v2, ...)
    } else if (method == "meeus") {
      d <- geosphere::distMeeus(v1, v2, ...)
    } else if (method == "vincentysphere") {
      d <- geosphere::distVincentySphere(v1, v2, ...)
    } else if (method == "vincentyellipsoid") {
      d <- geosphere::distVincentyEllipsoid(v1, v2, ...)
    }

    if (unit == "miles") {
      d <- d / 1609.344
    } else {
      d <- d / 1000
    }

    ret <- tibble::tibble(include = d <= max_dist)
    if (!is.null(distance_col)) {
      ret[[distance_col]] <- d
    }
    ret
  }

  valid_coords <- function(data, cols) {
    lon <- data[[cols[1]]]
    lat <- data[[cols[2]]]
    nrow(data) > 0 && is.numeric(lon) && is.numeric(lat) &&
      all(is.finite(lon) & abs(lon) <= 180) && all(is.finite(lat) & abs(lat) <= 90)
  }

  if (method == "haversine" && ...length() == 0L && is.numeric(max_dist) &&
      length(max_dist) == 1L && is.finite(max_dist) && max_dist >= 0 &&
      valid_coords(x, by$x) && valid_coords(y, by$y) &&
      requireNamespace("dbscan", quietly = TRUE)) {
    to_meters <- if (unit == "miles") 1609.344 else 1000
    radius <- formals(geosphere::distHaversine)$r
    angle <- min(pi, max_dist * to_meters / radius)
    # Round outwards so that candidates exactly at the cutoff reach the distance check.
    chord <- 2 * sin(angle / 2) + 64 * .Machine$double.eps
    index_matches <- function(v1, v2) haversine_matches(v1, v2, chord, match_fun)
    result <- fuzzy_join(x, y, multi_by = by, index_match_fun = index_matches, mode = mode)
  } else {
    result <- fuzzy_join(x, y, multi_by = by, multi_match_fun = match_fun, mode = mode)
  }
  ensure_distance_col(result, distance_col, mode)
}

haversine_matches <- function(x, y, chord, match_fun) {
  # On the unit sphere, arc distance increases monotonically with the chord.
  xyz <- function(coords) {
    lon <- coords[[1]] * (pi / 180)
    lat <- coords[[2]] * (pi / 180)
    cbind(cos(lat) * cos(lon), cos(lat) * sin(lon), sin(lat))
  }
  neighbors <- dbscan::frNN(xyz(y), eps = chord, query = xyz(x), sort = FALSE)$id
  i <- rep(seq_along(neighbors), lengths(neighbors))
  j <- as.integer(unlist(neighbors, use.names = FALSE))
  pairs <- tibble::tibble(x = i, y = j)
  if (!length(i)) return(pairs)

  distances <- match_fun(as.matrix(x)[i, , drop = FALSE], as.matrix(y)[j, , drop = FALSE])
  keep <- which(distances[[1]])
  if (!length(keep)) return(pairs[keep, ])
  dplyr::bind_cols(pairs[keep, ], distances[keep, -1, drop = FALSE])
}


#' @rdname geo_join
#' @export
geo_inner_join <- function(x, y, by = NULL, method = "haversine", max_dist = 1,
                           distance_col = NULL, ...) {
  geo_join(x, y, by, max_dist = max_dist, method = method, mode = "inner",
           distance_col = distance_col, ...)
}


#' @rdname geo_join
#' @export
geo_left_join <- function(x, y, by = NULL, method = "haversine", max_dist = 1,
                          distance_col = NULL, ...) {
  geo_join(x, y, by, max_dist = max_dist, method = method, mode = "left",
           distance_col = distance_col, ...)
}


#' @rdname geo_join
#' @export
geo_right_join <- function(x, y, by = NULL, method = "haversine", max_dist = 1,
                           distance_col = NULL, ...) {
  geo_join(x, y, by, max_dist = max_dist, method = method, mode = "right",
           distance_col = distance_col, ...)
}


#' @rdname geo_join
#' @export
geo_full_join <- function(x, y, by = NULL, method = "haversine", max_dist = 1,
                          distance_col = NULL, ...) {
  geo_join(x, y, by, max_dist = max_dist, method = method, mode = "full",
           distance_col = distance_col, ...)
}


#' @rdname geo_join
#' @export
geo_semi_join <- function(x, y, by = NULL, method = "haversine", max_dist = 1,
                          distance_col = NULL, ...) {
  geo_join(x, y, by, max_dist = max_dist, method = method, mode = "semi",
           distance_col = distance_col, ...)
}


#' @rdname geo_join
#' @export
geo_anti_join <- function(x, y, by = NULL, method = "haversine", max_dist = 1,
                          distance_col = NULL, ...) {
  geo_join(x, y, by, max_dist = max_dist, method = method, mode = "anti",
           distance_col = distance_col, ...)
}
