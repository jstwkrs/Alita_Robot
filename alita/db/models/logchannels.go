package models

import "time"

type LogChannel struct {
	ID           uint  `gorm:"primaryKey;autoIncrement" json:"-"`
	ChatID       int64 `gorm:"column:chat_id;uniqueIndex;not null" json:"chat_id"`
	LogChannelID int64 `gorm:"column:log_channel_id;not null" json:"log_channel_id"`
	// LogThreadID and ReportThreadID route entries into forum topics when the
	// log channel is a supergroup with Topics enabled (0 keeps the General topic).
	LogThreadID    int64 `gorm:"column:log_thread_id;not null;default:0" json:"log_thread_id"`
	ReportThreadID int64 `gorm:"column:report_thread_id;not null;default:0" json:"report_thread_id"`
	CatSettings    bool  `gorm:"column:cat_settings;default:true" json:"cat_settings"`
	CatAdmin       bool  `gorm:"column:cat_admin;default:true" json:"cat_admin"`
	CatUser        bool  `gorm:"column:cat_user;default:true" json:"cat_user"`
	CatAutomated   bool  `gorm:"column:cat_automated;default:true" json:"cat_automated"`
	CatReports     bool  `gorm:"column:cat_reports;default:true" json:"cat_reports"`
	CatOther       bool  `gorm:"column:cat_other;default:true" json:"cat_other"`
	// CatWarns is off by default: a log channel gets warn entries only once an
	// admin turns the category on.
	CatWarns bool `gorm:"column:cat_warns;not null;default:false" json:"cat_warns"`
	// CatJoins is off by default too: it can be one entry per join.
	CatJoins  bool      `gorm:"column:cat_joins;not null;default:false" json:"cat_joins"`
	CreatedAt time.Time `gorm:"column:created_at" json:"created_at,omitempty"`
	UpdatedAt time.Time `gorm:"column:updated_at" json:"updated_at,omitempty"`
}

func (LogChannel) TableName() string {
	return "log_channels"
}
