package com.mrgram.ui.navigation

object Routes {
    const val S1_WELCOME = "s1_welcome"
    const val S2_PERMISSIONS = "s2_permissions?returning={returning}"
    const val S3_PRESET = "s3_preset"
    const val MAIN_SHELL = "main_shell"
    const val S4_CHATS = "s4_chats"
    const val S5_CHANNELS = "s5_channels"
    const val S6_RADAR = "s6_radar"
    const val S7_SETTINGS = "s7_settings"
    const val S8_CONVERSATION = "s8_conversation/{chatId}"
    const val S9_QR_CONTACT = "s9_qr_contact?tab={tab}"
    const val S10_SOS = "s10_sos"
    const val S11_ROUTE_TRACE = "s11_route_trace/{msgId}"
    const val S12_LORA = "s12_lora"

    fun s2(returning: Boolean = false) = "s2_permissions?returning=$returning"
    fun s8(chatId: String) = "s8_conversation/$chatId"
    fun s9(tab: String = "scan") = "s9_qr_contact?tab=$tab"
    fun s11(msgId: String) = "s11_route_trace/$msgId"
}
