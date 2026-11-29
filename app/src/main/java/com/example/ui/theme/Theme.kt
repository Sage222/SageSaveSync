package com.example.ui.theme

import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.darkColorScheme
import androidx.compose.material3.lightColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.ui.graphics.Color

private val DriveDarkColorScheme = darkColorScheme(
    primary = DriveBluePrimary,
    onPrimary = DriveBlueOnPrimary,
    primaryContainer = DriveBlueContainer,
    onPrimaryContainer = DriveBlueOnContainer,
    secondary = DriveGreenSecondary,
    onSecondary = DriveGreenOnSecondary,
    secondaryContainer = DriveGreenContainer,
    onSecondaryContainer = DriveGreenOnContainer,
    tertiary = VioletDirect,
    onTertiary = Color(0xFF2A0054),
    tertiaryContainer = VioletDirectContainer,
    onTertiaryContainer = Color(0xFFF3E5F5),
    background = DriveDarkBackground,
    onBackground = DriveTextPrimary,
    surface = DriveDarkSurface,
    onSurface = DriveTextPrimary,
    surfaceVariant = DriveDarkSurfaceVariant,
    onSurfaceVariant = DriveTextSecondary,
    outline = DriveOutline,
    error = DriveRedError,
    onError = Color(0xFF601410),
    errorContainer = DriveRedContainer,
    onErrorContainer = Color(0xFFF9DEDC)
)

private val DriveLightColorScheme = lightColorScheme(
    primary = CyanDeepLight,
    onPrimary = Color.White,
    primaryContainer = Color(0xFFD2E3FC),
    onPrimaryContainer = Color(0xFF174EA6),
    secondary = EmeraldDeepLight,
    onSecondary = Color.White,
    secondaryContainer = Color(0xFFCEEAD6),
    onSecondaryContainer = Color(0xFF0D652D),
    tertiary = Color(0xFF9334E6),
    onTertiary = Color.White,
    background = DaylightBackground,
    onBackground = TextPrimaryLight,
    surface = DaylightSurface,
    onSurface = TextPrimaryLight,
    surfaceVariant = DaylightSurfaceVariant,
    onSurfaceVariant = TextSecondaryLight,
    outline = Color(0xFFDADCE0),
    error = Color(0xFFD93025),
    onError = Color.White
)

@Composable
fun MyApplicationTheme(
    darkTheme: Boolean = true,
    content: @Composable () -> Unit
) {
    val colorScheme = if (darkTheme) DriveDarkColorScheme else DriveLightColorScheme

    MaterialTheme(
        colorScheme = colorScheme,
        typography = Typography,
        content = content
    )
}
