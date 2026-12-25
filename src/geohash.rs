//! Geohash: a place as one number. Longitude and latitude are each halved again
//! and again, and the choices interleaved, so that places near each other mostly
//! share their first bits, and a box of the map is a range of numbers.

/// Halvings of each of longitude and latitude in a stored place: 52 bits, which
/// a score holds exactly.
pub const STEPS: u8 = 26;

/// Latitude ends here, as the projection of web maps does.
pub const LATITUDE_LIMIT: f64 = 85.051_128_78;
const EARTH_RADIUS: f64 = 6_372_797.560_856;
/// Half of the way around, in the projection.
const HALF_CIRCUMFERENCE: f64 = 20_037_726.37;

/// Degrees east and north.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Point {
    /// East of Greenwich.
    pub longitude: f64,
    /// North of the equator.
    pub latitude: f64,
}

/// A box of the map, by its hash of `steps * 2` bits.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Cell {
    bits: u64,
    steps: u8,
}

/// The edges of a box, in degrees.
#[derive(Clone, Copy)]
pub struct Area {
    /// The lowest longitude.
    pub west: f64,
    /// The lowest latitude.
    pub south: f64,
    /// The highest longitude.
    pub east: f64,
    /// The highest latitude.
    pub north: f64,
}

const WORLD: Area = Area {
    west: -180.0,
    south: -LATITUDE_LIMIT,
    east: 180.0,
    north: LATITUDE_LIMIT,
};

const EVEN: u64 = 0x5555_5555_5555_5555;
const ODD: u64 = !EVEN;

/// Moves the low 32 bits of `x` apart, to every other place.
fn spread(x: u32) -> u64 {
    let mut x = u64::from(x);

    for (shift, mask) in [
        (16, 0x0000_ffff_0000_ffff),
        (8, 0x00ff_00ff_00ff_00ff),
        (4, 0x0f0f_0f0f_0f0f_0f0f),
        (2, 0x3333_3333_3333_3333),
        (1, EVEN),
    ] {
        x = (x | (x << shift)) & mask;
    }

    x
}

/// Undoes `spread`.
fn gather(x: u64) -> u32 {
    let mut x = x & EVEN;

    for (shift, mask) in [
        (1, 0x3333_3333_3333_3333),
        (2, 0x0f0f_0f0f_0f0f_0f0f),
        (4, 0x00ff_00ff_00ff_00ff),
        (8, 0x0000_ffff_0000_ffff),
        (16, 0x0000_0000_ffff_ffff),
    ] {
        x = (x | (x >> shift)) & mask;
    }

    x as u32
}

impl Cell {
    /// The box holding `point`, with `south..north` as the whole latitude.
    fn within(point: Point, steps: u8, world: Area) -> Self {
        let parts = (1u64 << steps) as f64;
        let east = (point.longitude - world.west) / (world.east - world.west) * parts;
        let north = (point.latitude - world.south) / (world.north - world.south) * parts;
        Self {
            bits: spread(north as u32) | spread(east as u32) << 1,
            steps,
        }
    }

    /// The box of `steps` halvings that holds `point`.
    pub fn of(point: Point, steps: u8) -> Self {
        Self::within(point, steps, WORLD)
    }

    /// The box a stored score names.
    pub fn from_score(score: f64) -> Self {
        Self {
            bits: score as u64,
            steps: STEPS,
        }
    }

    /// Where its edges are.
    pub fn area(self) -> Area {
        let parts = (1u64 << self.steps) as f64;
        let (north, east) = (gather(self.bits), gather(self.bits >> 1));
        let at = |from: f64, to: f64, part: u32| from + f64::from(part) / parts * (to - from);
        Area {
            west: at(WORLD.west, WORLD.east, east),
            east: at(WORLD.west, WORLD.east, east.wrapping_add(1)),
            south: at(WORLD.south, WORLD.north, north),
            north: at(WORLD.south, WORLD.north, north.wrapping_add(1)),
        }
    }

    /// The middle of the box.
    pub fn centre(self) -> Point {
        let area = self.area();
        Point {
            longitude: ((area.west + area.east) / 2.0).clamp(WORLD.west, WORLD.east),
            latitude: ((area.south + area.north) / 2.0).clamp(WORLD.south, WORLD.north),
        }
    }

    /// The scores of the places in the box: from the first, short of the second.
    pub fn scores(self) -> (f64, f64) {
        let shift = u32::from(STEPS - self.steps) * 2;
        (
            (self.bits << shift) as f64,
            ((self.bits + 1) << shift) as f64,
        )
    }

    /// The box `east` boxes to the east and `north` to the north, going around
    /// at the edges.
    fn beside(self, east: i8, north: i8) -> Self {
        let width = 64 - u32::from(self.steps) * 2;
        let step = |bits: u64, moved: u64, kept: u64, by: i8| {
            // Filling the other bits lets a carry or a borrow pass through them.
            let other = kept >> width;
            let part = bits & (moved >> width);
            let part = match by {
                1.. => part.wrapping_add(other + 1),
                0 => part,
                _ => (part | other).wrapping_sub(other + 1),
            };
            part & (moved >> width)
        };
        let longitude = step(self.bits, ODD, EVEN, east);
        let latitude = step(self.bits, EVEN, ODD, north);
        Self {
            bits: longitude | latitude,
            ..self
        }
    }
}

/// The eleven characters that other geohash tools read, which span latitude
/// from pole to pole.
pub fn text(point: Point) -> String {
    const ALPHABET: &[u8] = b"0123456789bcdefghjkmnpqrstuvwxyz";
    let world = Area {
        south: -90.0,
        north: 90.0,
        ..WORLD
    };
    let bits = Cell::within(point, STEPS, world).bits;

    (0..11)
        .map(|i| match i {
            // There are only 52 bits, for eleven characters of five.
            10 => 0,
            _ => (bits >> (52 - (i + 1) * 5)) as usize & 0x1f,
        })
        .map(|i| char::from(ALPHABET[i]))
        .collect()
}

fn latitude_distance(from: f64, to: f64) -> f64 {
    EARTH_RADIUS * (to - from).to_radians().abs()
}

/// Metres between two places over a sphere.
pub fn distance(from: Point, to: Point) -> f64 {
    let v = ((to.longitude.to_radians() - from.longitude.to_radians()) / 2.0).sin();

    if v.abs() <= 1e-15 {
        return latitude_distance(from.latitude, to.latitude);
    }

    let (south, north) = (from.latitude.to_radians(), to.latitude.to_radians());
    let u = ((north - south) / 2.0).sin();
    let a = u * u + south.cos() * north.cos() * v * v;
    2.0 * EARTH_RADIUS * a.sqrt().asin()
}

/// What is searched. Lengths are in metres.
pub enum Shape {
    /// Everything within `radius` of `centre`.
    Circle {
        /// The middle.
        centre: Point,
        /// How far it reaches.
        radius: f64,
    },
    /// A rectangle around `centre`.
    Box {
        /// The middle.
        centre: Point,
        /// From west to east.
        width: f64,
        /// From south to north.
        height: f64,
    },
    /// Everything inside the corners, taken in turn.
    Polygon(Vec<Point>),
}

impl Shape {
    /// Where distances are measured from.
    pub fn centre(&self) -> Point {
        match self {
            Self::Circle { centre, .. } | Self::Box { centre, .. } => *centre,
            Self::Polygon(corners) => {
                // The mean direction from the middle of the earth.
                let (mut x, mut y, mut z) = (0.0f64, 0.0f64, 0.0f64);

                for corner in corners {
                    let (east, north) =
                        (corner.longitude.to_radians(), corner.latitude.to_radians());
                    x += north.cos() * east.cos();
                    y += north.cos() * east.sin();
                    z += north.sin();
                }

                let centre = Point {
                    longitude: y.atan2(x).to_degrees(),
                    latitude: z.atan2((x * x + y * y).sqrt()).to_degrees(),
                };

                if centre.latitude.abs() <= LATITUDE_LIMIT {
                    return centre;
                }

                // Corners that cancel out leave a pole, which has no hash.
                let bounds = self.bounds();
                Point {
                    longitude: (bounds.west + bounds.east) / 2.0,
                    latitude: (bounds.south + bounds.north) / 2.0,
                }
            }
        }
    }

    /// The degrees it lies within.
    fn bounds(&self) -> Area {
        let around = |centre: Point, width: f64, height: f64| {
            let north = (height / EARTH_RADIUS).to_degrees();
            // The edge further from the pole is the longer in degrees.
            let edge = if centre.latitude < 0.0 {
                centre.latitude - north
            } else {
                centre.latitude + north
            };
            let east = (width / EARTH_RADIUS / edge.to_radians().cos()).to_degrees();
            Area {
                west: centre.longitude - east,
                east: centre.longitude + east,
                south: centre.latitude - north,
                north: centre.latitude + north,
            }
        };

        match self {
            &Self::Circle { centre, radius } => around(centre, radius, radius),
            &Self::Box {
                centre,
                width,
                height,
            } => around(centre, width / 2.0, height / 2.0),
            Self::Polygon(corners) => {
                let mut bounds = Area {
                    west: WORLD.east,
                    east: WORLD.west,
                    south: WORLD.north,
                    north: WORLD.south,
                };

                for corner in corners {
                    bounds.west = bounds.west.min(corner.longitude);
                    bounds.east = bounds.east.max(corner.longitude);
                    bounds.south = bounds.south.min(corner.latitude);
                    bounds.north = bounds.north.max(corner.latitude);
                }

                bounds
            }
        }
    }

    /// How far `point` is from the centre, if it is inside.
    pub fn distance_within(&self, centre: Point, point: Point) -> Option<f64> {
        match self {
            &Self::Circle { radius, .. } => Some(distance(centre, point)).filter(|&d| d <= radius),
            &Self::Box { width, height, .. } => {
                // Latitude first, being the cheaper.
                let inside = latitude_distance(point.latitude, centre.latitude) <= height / 2.0
                    && distance(
                        point,
                        Point {
                            longitude: centre.longitude,
                            ..point
                        },
                    ) <= width / 2.0;
                inside.then(|| distance(centre, point))
            }
            Self::Polygon(corners) => {
                // A ray from the point crosses the edge an odd number of times
                // if it starts inside.
                let mut inside = false;
                let mut b = *corners.last()?;

                for &a in corners {
                    if (a.latitude > point.latitude) != (b.latitude > point.latitude)
                        && point.longitude
                            < (b.longitude - a.longitude) * (point.latitude - a.latitude)
                                / (b.latitude - a.latitude)
                                + a.longitude
                    {
                        inside = !inside;
                    }

                    b = a;
                }

                inside.then(|| distance(centre, point))
            }
        }
    }

    /// Up to nine boxes that together cover the shape: the one holding the
    /// centre and those around it, at a size to fit.
    pub fn cover(&self) -> Vec<Cell> {
        let centre = self.centre();
        let bounds = self.bounds();
        let reach = match self {
            &Self::Circle { radius, .. } => radius,
            &Self::Box { width, height, .. } => (width / 2.0).hypot(height / 2.0),
            Self::Polygon(_) => [
                (bounds.west, bounds.north),
                (bounds.east, bounds.north),
                (bounds.west, bounds.south),
                (bounds.east, bounds.south),
            ]
            .into_iter()
            .map(|(longitude, latitude)| {
                distance(
                    centre,
                    Point {
                        longitude,
                        latitude,
                    },
                )
            })
            .fold(0.0, f64::max),
        };
        let mut steps = steps_to_cover(reach, centre.latitude);
        let mut middle = Cell::of(centre, steps);
        // Near the edge of its box, the neighbours may not reach far enough.
        let short = middle.beside(0, 1).area().north < bounds.north
            || middle.beside(0, -1).area().south > bounds.south
            || middle.beside(1, 0).area().east < bounds.east
            || middle.beside(-1, 0).area().west > bounds.west;

        if steps > 1 && short {
            steps -= 1;
            middle = Cell::of(centre, steps);
        }

        let area = middle.area();
        // Sides on which the middle box already reaches past the shape.
        let done = |east: i8, north: i8| {
            steps >= 2
                && (north < 0 && area.south < bounds.south
                    || north > 0 && area.north > bounds.north
                    || east < 0 && area.west < bounds.west
                    || east > 0 && area.east > bounds.east)
        };
        let around = [
            (0, 0),
            (0, 1),
            (0, -1),
            (1, 0),
            (-1, 0),
            (1, 1),
            (-1, 1),
            (1, -1),
            (-1, -1),
        ];
        let cells =
            around.map(|(east, north)| (!done(east, north)).then(|| middle.beside(east, north)));
        let mut cover: Vec<Cell> = Vec::new();
        let mut last = 0;

        for (i, cell) in cells.into_iter().enumerate() {
            let Some(cell) = cell else { continue };

            // Very large boxes can go all the way around and meet again.
            if last != 0 && cells[last] == Some(cell) {
                continue;
            }

            cover.push(cell);
            last = i;
        }

        cover
    }
}

fn steps_to_cover(mut reach: f64, latitude: f64) -> u8 {
    if reach == 0.0 {
        return STEPS;
    }

    let mut steps = 1i32;

    while reach < HALF_CIRCUMFERENCE {
        reach *= 2.0;
        steps += 1;
    }

    // Wider towards the poles, where boxes are narrower.
    steps -= 2;
    steps -= i32::from(latitude.abs() > 66.0) + i32::from(latitude.abs() > 80.0);
    steps.clamp(1, i32::from(STEPS)) as u8
}
