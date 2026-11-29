use tray_icon::Icon;

const IMAGE_PATH: &str = "assets/image.jpg";

pub fn import_image() -> Icon {
    let image = image::open(IMAGE_PATH)
        .expect("Failed to open image")
        .to_rgba8();

    let (width, height) = image.dimensions();
    let rgba_data = image.into_raw();

    Icon::from_rgba(rgba_data, width, height)
        .expect("Failed to load icon")
}
