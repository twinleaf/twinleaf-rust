/// The packets, streams and cuts the codec properties draw from.
///
/// Whether a payload is valid for its type is the check of
/// [`proto::packet`](crate::proto::packet), whose tests hold it to the layout
/// of each payload. The codecs are held to what it says.
pub(crate) mod strategy;
