//! The padding around a picture that is smaller than its coded size.
//!
//! The codecs code whole blocks: a 1920x1080 picture is coded as 1920x1088.
//! The stream crops the padding, but it shares blocks with the picture's edge.
//! Repeating the edge makes it cheap to code, and keeps other colours away from
//! the picture.

/// A copy from the picture's edge into the padding, in samples of one plane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EdgeCopy {
    /// The first sample to copy, in the picture.
    pub from: (u32, u32),
    /// Where it goes, in the padding.
    pub to: (u32, u32),
    /// The width and height of the copy.
    pub size: (u32, u32),
}

/// The size of a plane at the coded size, when it has `plane` samples at the
/// `picture`'s size: chroma has half of them where it is subsampled.
pub(crate) fn coded_plane(plane: (u32, u32), picture: (u32, u32), coded: (u32, u32)) -> (u32, u32) {
    let side = |plane: u32, picture: u32, coded: u32| {
        if plane < picture { coded / 2 } else { coded }
    };
    (
        side(plane.0, picture.0, coded.0),
        side(plane.1, picture.1, coded.1),
    )
}

/// The copies that fill the padding of a plane whose picture has the size
/// `picture`, and which is coded at the size `coded`.
///
/// The padding below repeats the last row, the padding on the right the last
/// column. The corner between them takes the end of the last row, one copy for
/// each of its rows, instead of one for each sample.
pub(crate) fn edge_copies(picture: (u32, u32), coded: (u32, u32)) -> Vec<EdgeCopy> {
    let (width, height) = picture;
    if width == 0 || height == 0 {
        return Vec::new();
    }
    let corner = coded.0.saturating_sub(width).min(width);
    let columns = (width..coded.0).map(|x| EdgeCopy {
        from: (width - 1, 0),
        to: (x, 0),
        size: (1, height),
    });
    let rows = (height..coded.1).flat_map(|y| {
        let row = EdgeCopy {
            from: (0, height - 1),
            to: (0, y),
            size: (width, 1),
        };
        let end = EdgeCopy {
            from: (width - corner, height - 1),
            to: (width, y),
            size: (corner, 1),
        };
        std::iter::once(row).chain((corner > 0).then_some(end))
    });
    columns.chain(rows).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A coded plane after the copies, with each picture sample's own number
    /// and `None` where nothing was written.
    fn filled(picture: (u32, u32), coded: (u32, u32)) -> Vec<Vec<Option<u32>>> {
        let mut plane = vec![vec![None; coded.0 as usize]; coded.1 as usize];
        for y in 0..picture.1 {
            for x in 0..picture.0 {
                plane[y as usize][x as usize] = Some(y * picture.0 + x);
            }
        }
        let source = plane.clone();
        for copy in edge_copies(picture, coded) {
            for y in 0..copy.size.1 {
                for x in 0..copy.size.0 {
                    let from = source[(copy.from.1 + y) as usize][(copy.from.0 + x) as usize];
                    let to = &mut plane[(copy.to.1 + y) as usize][(copy.to.0 + x) as usize];
                    assert!(from.is_some() && to.is_none(), "{copy:?}");
                    *to = from;
                }
            }
        }
        plane
    }

    #[test]
    fn the_last_row_and_column_repeat_in_the_padding() {
        let plane = filled((22, 9), (32, 16));
        for (y, row) in plane.iter().enumerate() {
            for (x, sample) in row.iter().enumerate() {
                let sample = sample.expect("a sample without a value");
                let (from_x, from_y) = (sample as usize % 22, sample as usize / 22);
                assert_eq!(from_y, y.min(8));
                if y < 9 || x < 22 {
                    assert_eq!(from_x, x.min(21));
                }
            }
        }
    }

    #[test]
    fn full_hd_needs_eight_rows() {
        let luma = edge_copies((1920, 1080), (1920, 1088));
        assert_eq!(luma.len(), 8);
        assert!(
            luma.iter()
                .all(|copy| copy.from == (0, 1079) && copy.size == (1920, 1))
        );
        assert_eq!(edge_copies((960, 540), (960, 544)).len(), 4);
        // A picture that is made of whole blocks has no padding.
        assert_eq!(edge_copies((2560, 1440), (2560, 1440)), []);
    }
}
